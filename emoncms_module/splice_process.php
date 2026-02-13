<?php
/*
    Splice — emonCMS postprocess module process

    Drop this file into:
        /opt/emoncms/modules/postprocess/processes/splice_process.php

    It will then appear in the emonCMS postprocess web UI alongside
    "Power to kWh" and other batch processes.

    What it does:
        Splices two or more PHPFina feeds into a single new feed,
        with user-chosen start-points and a common target interval.
*/

class SpliceProcess
{
    private $mysqli;
    private $feed;
    private $dir;

    public function __construct($mysqli, $feed, $dir)
    {
        $this->mysqli = $mysqli;
        $this->feed = $feed;
        $this->dir = $dir;
    }

    public function description()
    {
        return array(
            "name"        => "Splice feeds",
            "description" => "Splice multiple PHPFina feeds together at specified start-points, "
                           . "resampling to a common interval. Creates a new PHPFina feed.",
            "settings"    => array(
                "source_feeds"    => array("type" => "text",   "short" => "Comma-separated feed IDs"),
                "startpoints"     => array("type" => "text",   "short" => "Comma-separated start timestamps (leave blank for defaults)"),
                "target_interval" => array("type" => "select", "short" => "Target interval",
                    "options" => array(
                        5    => "5 sec",
                        10   => "10 sec",
                        15   => "15 sec",
                        20   => "20 sec",
                        30   => "30 sec",
                        60   => "1 min",
                        120  => "2 min",
                        300  => "5 min",
                        600  => "10 min",
                        1200 => "20 min",
                        1800 => "30 min",
                        3600 => "1 hr"
                    )
                )
            )
        );
    }

    public function process($settings)
    {
        global $feed_settings, $redis;

        // Parse settings
        $feed_ids = array_map('intval', explode(",", $settings['source_feeds']));
        $startpoint_input = isset($settings['startpoints']) ? trim($settings['startpoints']) : "";
        $target_interval = intval($settings['target_interval']);

        if (count($feed_ids) < 1) {
            return array("success" => false, "message" => "At least one source feed is required.");
        }

        $valid_intervals = array(5, 10, 15, 20, 30, 60, 120, 300, 600, 1200, 1800, 3600);
        if (!in_array($target_interval, $valid_intervals)) {
            return array("success" => false, "message" => "Invalid target interval.");
        }

        // Load PHPFina engine
        require_once "Lib/PHPFina.php";
        require_once "Lib/EmonLogger.php";

        $phpfina_dir = isset($feed_settings['phpfina']['datadir'])
            ? $feed_settings['phpfina']['datadir']
            : "/var/lib/phpfina/";

        $engine = new PHPFina($feed_settings['phpfina']);

        // Validate source feeds and collect metadata
        $feeds = array();
        $intervals = array();
        $startpoints = array();
        $source_startpoints = array();
        $feed_name = "";

        $custom_starts = array();
        if (!empty($startpoint_input)) {
            $custom_starts = array_map('intval', explode(",", $startpoint_input));
        }

        $n = 1;
        foreach ($feed_ids as $idx => $fid) {
            $result = $this->mysqli->query("SELECT * FROM feeds WHERE id='" . intval($fid) . "'");
            if (!$result->num_rows) {
                return array("success" => false, "message" => "Feed $fid does not exist.");
            }

            $row = $result->fetch_array();
            if ($row["engine"] != 5) {
                return array("success" => false, "message" => "Feed $fid is not PHPFina (engine 5).");
            }

            $feeds[$n] = $fid;
            $feed_name = $row['name'];

            $meta = $engine->get_meta($fid);
            if (!$meta) {
                return array("success" => false, "message" => "Cannot read metadata for feed $fid.");
            }

            $source_startpoints[$n] = $meta->start_time;
            $intervals[$n] = $meta->interval;

            // Use custom startpoint if provided, otherwise use feed start
            if (isset($custom_starts[$idx]) && $custom_starts[$idx] > 0) {
                $sp = $custom_starts[$idx];
                if ($sp < $meta->start_time) {
                    return array("success" => false, "message" => "Startpoint for feed $fid ($sp) is before the feed start time ({$meta->start_time}).");
                }
                if ($n > 1 && $sp < $startpoints[$n-1]) {
                    return array("success" => false, "message" => "Startpoints must be in chronological order. Feed $fid startpoint is before previous.");
                }
                $startpoints[$n] = $sp;
            } else {
                $startpoints[$n] = $meta->start_time;
            }

            if ($n > 1 && $startpoints[$n] < $startpoints[$n-1]) {
                return array("success" => false, "message" => "Each startpoint must be later than the previous. Feed $fid fails this check.");
            }

            $n++;
        }

        $nfeeds = count($feeds);

        // Validate target interval against source intervals
        $min_interval = min($intervals);
        if ($target_interval > $min_interval) {
            return array("success" => false, "message" => "Target interval ({$target_interval}s) exceeds the smallest source interval ({$min_interval}s).");
        }

        foreach ($intervals as $i) {
            if ($i % $target_interval != 0) {
                return array("success" => false, "message" => "Target interval ({$target_interval}s) does not evenly divide source interval ({$i}s).");
            }
        }

        // Calculate endpoint from last feed
        $last_n = $nfeeds;
        $lastfeednbytes = filesize($phpfina_dir . $feeds[$last_n] . ".dat");
        $lastfeednpoints = floor($lastfeednbytes / 4.0);
        $endpoint = $startpoints[$last_n] + $intervals[$last_n] * $lastfeednpoints;

        // Create target feed
        $new_feed = $feed_name . " Spliced";
        $datatype = 1; // DataType::REALTIME
        $userid = 1;

        $stmt = $this->mysqli->prepare("INSERT INTO feeds (userid, name, datatype, public, engine) VALUES (?, ?, ?, false, '5')");
        $stmt->bind_param("isi", $userid, $new_feed, $datatype);
        $stmt->execute();
        $target = $this->mysqli->insert_id;
        $stmt->close();

        if ($target == 0) {
            return array("success" => false, "message" => "Failed to create feed in database.");
        }

        // Clear redis cache
        if ($redis && $redis->exists("user:feeds:$userid")) {
            $redis->del("user:feeds:$userid");
            $redis->del("feed:lastvalue:$target");
        }

        $engine->create($target, array("interval" => $target_interval));

        // Splice and resample
        $timepos = $startpoints[1];
        $points_written = 0;
        $val = 0;

        foreach ($feeds as $n => $feedid) {
            $feedendpoint = isset($startpoints[$n+1]) ? $startpoints[$n+1] : $endpoint;
            $sourcetimepos = $source_startpoints[$n];

            while ($dp = $engine->readnext($feeds[$n]))
            {
                if ($timepos >= $feedendpoint) break;

                if ($sourcetimepos < $startpoints[$n]) {
                    $sourcetimepos += $intervals[$n];
                    continue;
                }

                $tm = $dp['time'];
                $val = $dp['value'];

                if (is_nan($val)) {
                    $timepos += $intervals[$n];
                    $sourcetimepos += $intervals[$n];
                    continue;
                }

                $engine->prepare($target, $tm, $val);

                $timepos += $intervals[$n];
                $sourcetimepos += $intervals[$n];
                $points_written++;
            }
        }
        $engine->save();

        // Update last value
        $this->mysqli->query("UPDATE feeds SET value='" . floatval($val) . "' WHERE id='" . intval($target) . "'");

        // Set file ownership
        exec("chown www-data:www-data " . $phpfina_dir . $target . ".meta");
        exec("chown www-data:www-data " . $phpfina_dir . $target . ".dat");

        // Clear redis cache again
        if ($redis && $redis->exists("user:feeds:$userid")) {
            $redis->del("user:feeds:$userid");
            $redis->del("feed:lastvalue:$target");
        }

        return array(
            "success" => true,
            "message" => "Spliced " . number_format($points_written) . " points into new feed $target ($new_feed)."
        );
    }
}
