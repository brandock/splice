<?php

    //=============================================================================
    /*
     Splice

     This script does two things.

         1) Splices together multiple PHPFina feeds at user-specified start-points.
         2) Resamples all source feeds at a user-specified common-denominator interval.

    */

    $low_memory_mode = false;
    define('EMONCMS_EXEC', 1);
    require "Lib/PHPFina.php";
    require "Lib/EmonLogger.php";

    $userid = 1; //modify if different userid is needed

    chdir("/var/www/html/emoncms"); //some installations use /var/www/emoncms

    if (!file_exists("process_settings.php")) {
        echo "ERROR: This is not a valid emoncms directory, please retry\n"; die;
    }
    // Load emoncms install
    require "process_settings.php";

    $mysqli = @new mysqli($server,$username,$password,$database);

    if (class_exists('Redis') && $redis_enabled) {
        $redis = new Redis();
        $connected = $redis->connect("127.0.0.1");
        if (!$connected) {
            echo "Can't connect to redis database, it may be that redis-server is not installed or started see readme for redis installation"; die;
        }
    } else {
        $redis = false;
    }

    $engine = new PHPFina($feed_settings['phpfina']);

    $result = $mysqli->query("SELECT id, name FROM feeds WHERE `engine` = '5'");
    echo "\nAvailable PHPFina feeds:\n";
    while($row = mysqli_fetch_assoc($result))
    {
        echo "  " . $row["id"] . " - " . $row["name"] . "\n";
    }
    echo "\n";

    //=============================================================================
    // Source feed selection

    $source = 0;
    $n = 1;
    $feeds = array();
    $source_startpoints = array();
    $startpoints = array();
    $intervals = array();

    do {
        $source = stdin("Please enter feed ID {$n} or press return to continue: ");

        if (empty($source)) break;

        $result = $mysqli->query("SELECT * FROM feeds WHERE id='" . intval($source) . "'");

        if (!$result->num_rows) {
            echo "ERROR: Feed does not exist\n";
            continue;
        }

        $row = $result->fetch_array();
        if ($row["engine"] != 5) {
            echo "ERROR: Please choose a PHPFina feed (engine 5)\n";
            continue;
        }

        $feeds[$n] = $source;

        $sourcemeta = $engine->get_meta($source);

        $startpoints[$n] = $sourcemeta->start_time;
        $source_startpoints[$n] = $sourcemeta->start_time;
        $intervals[$n] = $sourcemeta->interval;

        echo "Feed start time (default): {$startpoints[$n]}\n";
        echo "Feed interval: {$intervals[$n]}s\n";

        do {
            $startselect = stdin("Enter a start point or press enter: ");

            if (empty($startselect) && $n > 1 && $startpoints[$n] < $startpoints[$n-1]) {
                echo "\nERROR: Each startpoint must be later than the one for the previous feed\n";
                continue;
            }

            if (empty($startselect)) break;

            if (!is_numeric($startselect)) {
                echo "\nERROR: Must be numeric\n";
                $startselect = "";
                continue;
            }

            if ($startselect < $startpoints[$n]) {
                echo "\nERROR: Must be greater than the feed start time\n";
                $startselect = "";
                continue;
            }

            if ($n > 1 && $startselect < $startpoints[$n-1]) {
                echo "\nERROR: Each startpoint must be later than the one for the previous feed\n";
                $startselect = "";
                continue;
            }

            $startpoints[$n] = $startselect;

        } while (empty($startselect));

        $n++;

    } while(!empty($source));

    if (empty($feeds)) die;

    $lastfeednbytes = filesize($feed_settings['phpfina']['datadir'] . $feeds[$n-1] . ".dat");
    $lastfeednpoints = floor($lastfeednbytes / 4.0);
    $endpoint = $startpoints[$n-1] + $intervals[$n-1] * $lastfeednpoints;

    //=============================================================================
    // Get the interval for the new feed

    $min_interval = min($intervals);

    do {
        echo "\nSelect the interval for the target feed.\n";
        echo "5. 5 sec\n".
              "10. 10 sec\n".
              "15. 15 sec\n".
              "20. 20 sec\n".
              "30. 30 sec\n".
              "60. 1 min\n".
              "120. 2 min\n".
              "300. 5 min\n".
              "600. 10 min\n".
              "1200. 20 min\n".
              "1800. 30 min\n".
              "3600. 1 hr\n";

        $target_interval = stdin("Seconds: ");

        if ($target_interval > $min_interval) {
            echo "ERROR: The target interval cannot exceed the smallest source feed interval ({$min_interval}s).\n";
            $target_interval = "";
            continue;
        }

        foreach ($intervals as $i) {
            if ($i % $target_interval != 0) {
                echo "ERROR: The target interval must evenly divide all source intervals.\n";
                echo "Your choice does not divide {$i}s.\n";
                $target_interval = "";
                continue 2;
            }
        }

        if (in_array($target_interval, array(5, 10, 15, 20, 30, 60, 120, 300, 600, 1200, 1800, 3600))) break;

        $target_interval = "";
        echo "Please select one of the listed intervals.\n";
    } while (empty($target_interval));

    //=============================================================================
    // Display the source start points and commit to continue

    echo "\n--- Splice Plan ---\n";
    echo "Target engine: PHPFina\n";
    echo "Target interval: {$target_interval}s\n\n";

    foreach ($feeds as $n => $feedid) {
        echo "Feed: {$n}    Source: {$feeds[$n]}  From: {$startpoints[$n]}";
        if (isset($startpoints[$n+1])) {
            echo "  To: " . ($startpoints[$n+1]-1) . "\n";
        }
    }
    echo "  To: {$endpoint}\n";

    $go = "";
    while ($go != "Y" && $go != "y" && $go != "N" && $go != "n") {
        $go = stdin("\nCreate Feed? (y/n): ");
    }
    if ($go == "n" || $go == "N") die;

    //=============================================================================
    // Create the new feed
    $target = 0;

    $new_feed = $row['name'] . " Spliced";
    $datatype = DataType::REALTIME;

    $stmt = $mysqli->prepare("INSERT INTO feeds (userid, name, datatype, public, engine) VALUES (?, ?, ?, false, '5')");
    $stmt->bind_param("isi", $userid, $new_feed, $datatype);
    $stmt->execute();
    $target = $mysqli->insert_id;
    $stmt->close();

    // force a reload of the feeds table
    if ($redis && $redis->exists("user:feeds:$userid")) {
        $redis->del("user:feeds:$userid");
        $redis->del("feed:lastvalue:$target");
    }

    if ($target == 0) {
        echo "\nError inserting feed into MySQL database.";
        die;
    }

    $engine->create($target, array("interval" => $target_interval));

    echo "\n";
    echo "Target feed id : $target\n";
    echo "Target interval: $target_interval\n";

    $go = "";
    while ($go != "Y" && $go != "y" && $go != "N" && $go != "n") {
        $go = stdin("\nStart splicing? (y/n): ");
    }
    if ($go == "n" || $go == "N") die;


    //=============================================================================
    // Splice and resample

    $timepos = $startpoints[1];
    $points_written = 0;

    foreach ($feeds as $n => $feedid) {

        $feedendpoint = isset($startpoints[$n+1]) ? $startpoints[$n+1] : $endpoint;

        $sourcetimepos = $source_startpoints[$n];

        // How many target slots each source point spans
        $ratio = $intervals[$n] / $target_interval;

        echo "\nSplicing feed {$feeds[$n]} (interval {$intervals[$n]}s, ratio {$ratio}:1)...\n";

        while ($dp = $engine->readnext($feeds[$n]))
        {
            if ($timepos >= $feedendpoint) break;

            // Skip datapoints before the chosen startpoint
            if ($sourcetimepos < $startpoints[$n]) {
                $sourcetimepos += $intervals[$n];
                continue;
            }

            $tm = $dp['time'];
            $val = $dp['value'];

            // Skip NaN values from source — don't propagate bad data
            if (is_nan($val)) {
                $timepos += $intervals[$n];
                $sourcetimepos += $intervals[$n];
                continue;
            }

            $engine->prepare($target, $tm, $val);

            if ($low_memory_mode) $engine->save();

            // Advance time by one full source interval
            $timepos += $intervals[$n];
            $sourcetimepos += $intervals[$n];

            $points_written++;
            if ($points_written % 10000 == 0) {
                echo "  " . number_format($points_written) . " points written...\r";
            }
        }

    }
    $engine->save();

    $mysqli->query("UPDATE feeds SET value='" . floatval($val) . "' WHERE id='" . intval($target) . "'");

    exec("chown www-data:www-data " . $feed_settings['phpfina']['datadir'] . $target . ".meta");
    exec("chown www-data:www-data " . $feed_settings['phpfina']['datadir'] . $target . ".dat");

    // force a reload of the feeds table
    if ($redis && $redis->exists("user:feeds:$userid")) {
        $redis->del("user:feeds:$userid");
        $redis->del("feed:lastvalue:$target");
    }

    echo "\n";
    echo "Wrote " . number_format($points_written) . " points to target feed id: $target\n";

    function stdin($prompt = null){
        if ($prompt) {
            echo $prompt;
        }
        $fp = fopen("php://stdin", "r");
        $line = rtrim(fgets($fp, 1024));
        return $line;
    }
