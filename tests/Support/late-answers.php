<?php

declare(strict_types=1);

// A router for PHP's own web server: it passes each request on at once, and holds back only the answer. With NO_ANSWERS_SECONDS,
// each kind of request about a task meets an outage for that long instead: the Server gets the first one, but its answer is lost.
$outage = (float) getenv('NO_ANSWERS_SECONDS');
$fault = null;
if ($outage > 0 && preg_match('~/worker/[a-z-]+/([^/]+)/(?:.*/)?([a-z-]+)\z~', $_SERVER['REQUEST_URI'], $about) === 1) {
    $file = getenv('NO_ANSWERS_STATE').'/'.$about[2].'-'.$about[1];
    $state = @fopen($file, 'x+') ?: fopen($file, 'r+');
    flock($state, LOCK_EX);
    [$since, $count] = explode(' ', stream_get_contents($state) ?: microtime(true).' 0');
    if (microtime(true) - (float) $since < $outage) {
        $fault = (int) $count;
        rewind($state);
        fwrite($state, $since.' '.($fault + 1));
    }
    fclose($state);
}
$faults = [[503, '{"message":"Service Unavailable","reason":"storage_unavailable"}'], [500, '{"message":"Server Error","reason":"invalid_history_sequence"}'],
    [503, '<html>Service Unavailable</html>'], [429, '{"reason":"too_many_requests"}'],
    [503, '{"reason":"failure_codec_unavailable","retryable":false}']];
if ($fault > 0) {
    [$status, $body] = $faults[$fault % count($faults)];
    http_response_code($status);
    header('Content-Type: '.($body[0] === '<' ? 'text/html' : 'application/json'));
    exit($body);
}
$headers = [];
foreach (getallheaders() as $name => $value) {
    if (!in_array(strtolower($name), ['host', 'connection', 'content-length', 'expect'], true)) {
        $headers[] = $name.': '.$value;
    }
}
$request = curl_init(getenv('LATE_ANSWERS_FROM').$_SERVER['REQUEST_URI']);
curl_setopt_array($request, [CURLOPT_CUSTOMREQUEST => $_SERVER['REQUEST_METHOD'], CURLOPT_HTTPHEADER => $headers, CURLOPT_RETURNTRANSFER => true,
    CURLOPT_HEADERFUNCTION => static function (CurlHandle $request, string $line): int {
        if (preg_match('/\A(?:content-type|content-encoding|x-durable)/i', $line) === 1) {
            header(trim($line));
        }

        return strlen($line);
    }] + (($body = (string) file_get_contents('php://input')) === '' ? [] : [CURLOPT_POSTFIELDS => $body]));
$answer = curl_exec($request);
http_response_code($answer === false ? 502 : curl_getinfo($request, CURLINFO_RESPONSE_CODE));
usleep((int) getenv('LATE_ANSWERS_MICROSECONDS'));
if ($fault === 0) {
    http_response_code($faults[0][0]);
    header('Content-Type: application/json');
    header_remove('Content-Encoding');
    exit($faults[0][1]);
}
echo $answer;
