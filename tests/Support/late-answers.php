<?php

declare(strict_types=1);

// A router for PHP's own web server: it passes each request on at once, and holds back only the answer.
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
echo $answer;
