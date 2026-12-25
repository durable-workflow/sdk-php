<?php

declare(strict_types=1);

// Real local HTTP transport for lease/process tests, with no application runtime.
$file = getenv('LEASE_TEST_STATE');
$handle = fopen($file, 'c+');
flock($handle, LOCK_EX);
$state = json_decode(stream_get_contents($handle), true, 32, JSON_THROW_ON_ERROR);
$path = parse_url($_SERVER['REQUEST_URI'], PHP_URL_PATH);
$body = json_decode(file_get_contents('php://input'), true) ?? [];
$now = microtime(true);
if (str_ends_with($path, '/activity-tasks/poll') && isset($state['poll_wait_micros'])) {
    // A long poll that waits for the activity: the Server's clocks start when it hands it out.
    usleep($state['poll_wait_micros']);
    $now = microtime(true);
}
$stamp = static fn (float $value): string => (new DateTimeImmutable('@'.sprintf('%.6F', $value)))
    ->setTimezone(new DateTimeZone('UTC'))->format('Y-m-d\TH:i:s.u\Z');
$state['requests'][] = ['path' => $path, 'body' => $body,
    'namespace' => $_SERVER['HTTP_X_NAMESPACE'] ?? null,
    'authorization' => $_SERVER['HTTP_AUTHORIZATION'] ?? null,
    'bootstrap' => $_SERVER['HTTP_X_MAINTENANCE_BOOTSTRAP'] ?? null];
$status = 200;
$response = [];
// Slow or flaky runtime renewals (sdk-php#445): the first N renew-lease
// requests are delayed or answered 503; renew_status refuses every one, and
// renew_refuse_after refuses each one after the first N.
$renewDelay = 0;
$renewUnavailable = false;
if (str_ends_with($path, '/renew-lease')) {
    $attempt = $state['renew_attempts'] = ($state['renew_attempts'] ?? 0) + 1;
    $renewDelay = $attempt <= ($state['renew_delay_first'] ?? 0) ? ($state['renew_delay_micros'] ?? 0) : 0;
    $renewUnavailable = $attempt <= ($state['renew_unavailable_first'] ?? 0);
}
$expectedToken = isset($state['authentication_file']) ? trim(file_get_contents($state['authentication_file'])) : 'fixture-worker';
if (($_SERVER['HTTP_AUTHORIZATION'] ?? '') !== 'Bearer '.$expectedToken) {
    $status = 401;
    $response = ['reason' => 'wrong_credential'];
} elseif ($path === '/api/cluster/info') {
    $response = ['version' => '3.77.0', 'worker_protocol' => ['server_capabilities' => ['activity_lease_renewal' => true]]];
} elseif ($path === '/api/worker/heartbeat' && ($state['registration_superseded'] ?? false)) {
    // Another worker took over this worker's workflow tasks.
    $status = 409;
    $response = ['reason' => 'worker_registration_superseded', 'worker_id' => 'owner'];
} elseif ($path === '/api/worker/heartbeat') {
    $response = ['worker_id' => 'owner', 'acknowledged' => true];
} elseif (str_ends_with($path, '/activity-tasks/poll')
    && ($state['delivery_count'] ?? 0) < ($state['activity_count'] ?? 1)) {
    $state['delivered'] = true;
    $state['delivery_count'] = ($state['delivery_count'] ?? 0) + 1;
    $suffix = $state['delivery_count'] === 1 ? '' : '-'.$state['delivery_count'];
    $state['identity'] = ['task_id' => 'task'.$suffix, 'workflow_task_id' => 'task'.$suffix,
        'activity_execution_id' => 'execution'.$suffix, 'activity_attempt_id' => 'attempt'.$suffix];
    $state['closed'] = false;
    $state['expiry'] = $now + ($state['lease_seconds'] ?? 3);
    $state['progress_at'] = $now;
    $state['business_at'] = isset($state['business_seconds']) ? $now + $state['business_seconds'] : null;
    $deadlines = [];
    if ($state['business_at'] !== null) {
        $deadlines['start_to_close'] = $stamp($state['business_at']);
    }
    if (isset($state['heartbeat_seconds'])) {
        $deadlines['heartbeat'] = $stamp($now + $state['heartbeat_seconds']);
    }
    $provisional = ($state['provisional'] ?? false) ? ['admission_required' => true] : [];
    if ($provisional !== []) {
        // server#1598: a reservation starts no clocks; admission grants the lease and deadlines.
        $state['admitted'] = false;
        $state['expiry'] = $now + ($state['provisional_seconds'] ?? 5);
        $deadlines = [];
    }
    $response = ['task' => $state['identity'] + ['workflow_id' => 'workflow', 'run_id' => 'run', 'attempt_number' => 1,
        'activity_type' => 'slow', 'task_queue' => 'queue', 'lease_owner' => 'owner', 'payload_codec' => 'avro',
        'namespace' => 'tenant', 'lease_expires_at' => $stamp($state['expiry']), 'deadlines' => $deadlines,
        'retry_policy' => ['heartbeat_timeout' => $state['heartbeat_seconds'] ?? null]] + $provisional,
        'server_time' => $stamp($now), 'poll_status' => 'leased'];
} elseif (str_ends_with($path, '/admit') && ($state['provisional'] ?? false)) {
    $state['admit_requests'] = ($state['admit_requests'] ?? 0) + 1;
    $state['renewals_before_admission'] = $state['renewals'] ?? 0;
    $state['admitted'] = true;
    $state['expiry'] = $now + ($state['lease_seconds'] ?? 3);
    $state['progress_at'] = $now;
    $state['business_at'] = isset($state['business_seconds']) ? $now + $state['business_seconds'] : null;
    $deadlines = [];
    if ($state['business_at'] !== null) {
        $deadlines['start_to_close'] = $stamp($state['business_at']);
    }
    if (isset($state['heartbeat_seconds'])) {
        $deadlines['heartbeat'] = $stamp($now + $state['heartbeat_seconds']);
    }
    $response = ['task_id' => $state['identity']['task_id'], 'activity_attempt_id' => $state['identity']['activity_attempt_id'],
        'lease_owner' => 'owner', 'attempt_number' => 1, 'outcome' => 'admitted',
        'lease_expires_at' => $stamp($state['expiry']), 'deadlines' => $deadlines];
} elseif (str_ends_with($path, '/poll')) {
    $response = ['task' => null, 'poll_status' => 'empty'];
} elseif (str_ends_with($path, '/renew-lease') && (isset($state['renew_status'])
    || ($state['renew_attempts'] ?? 0) > ($state['renew_refuse_after'] ?? PHP_INT_MAX))) {
    // A Server decision, such as a cancelled run or activity.
    $status = $state['renew_status'] ?? 409;
    $response = ['reason' => $state['renew_refuse_reason'] ?? 'fixture_refused_renewal']
        + (($state['cancel_requested'] ?? false) ? ['cancel_requested' => true, 'can_continue' => false] : []);
} elseif ($renewUnavailable) {
    // An upstream outage: no protocol body.
    $status = 503;
    $response = null;
} elseif (str_ends_with($path, '/heartbeat') && ($state['cancel_requested'] ?? false)) {
    $response = $state['identity'] + ['lease_owner' => 'owner', 'can_continue' => false, 'cancel_requested' => true,
        'reason' => 'attempt_closed', 'heartbeat_recorded' => false];
} elseif (str_ends_with($path, '/renew-lease') || str_ends_with($path, '/heartbeat')) {
    $heartbeat = str_ends_with($path, '/heartbeat');
    $live = $now < $state['expiry'] && !($state['closed'] ?? false)
        && (!($state['provisional'] ?? false) || ($state['admitted'] ?? false))
        && !($heartbeat && ($state['deny_heartbeat'] ?? false))
        && ($state['business_at'] === null || $now < $state['business_at'])
        && (!isset($state['heartbeat_seconds']) || $now < $state['progress_at'] + $state['heartbeat_seconds']);
    if ($live) {
        $state['expiry'] = ($state['lease_ceiling'] ?? false) ? $state['expiry'] : $now + ($state['lease_seconds'] ?? 3);
        if ($heartbeat) {
            $state['progress_at'] = $now;
            $state['heartbeats'] = ($state['heartbeats'] ?? 0) + 1;
        } else {
            $state['renewals'] = ($state['renewals'] ?? 0) + 1;
        }
    }
    $response = $state['identity'] + ['workflow_instance_id' => 'workflow', 'workflow_run_id' => 'run',
        'attempt_number' => 1, 'lease_owner' => 'owner', 'can_continue' => $live, 'cancel_requested' => false,
        'lease_renewed' => $live && !$heartbeat, 'heartbeat_recorded' => $live && $heartbeat,
        'lease_expires_at' => $stamp($state['expiry']), 'server_time' => $stamp($now),
        'last_heartbeat_at' => $stamp($state['progress_at']),
        'heartbeat_deadline_at' => isset($state['heartbeat_seconds'])
            ? $stamp($state['progress_at'] + $state['heartbeat_seconds']) : null,
        'reason' => $live ? null : 'deadline_elapsed'];
    if ($state['released_shapes'] ?? false) {
        // Published PHP 2.11.8 and native 3.0.x: no progress before the first
        // application heartbeat, and heartbeat replies omit the deadline.
        if (!isset($state['heartbeats'])) {
            $response['last_heartbeat_at'] = null;
        }
        if ($heartbeat) {
            $response = array_intersect_key($response, array_flip(['task_id', 'activity_attempt_id', 'lease_owner',
                'cancel_requested', 'can_continue', 'reason', 'heartbeat_recorded', 'lease_expires_at',
                'last_heartbeat_at'])) + ['run_closed_reason' => null, 'run_closed_at' => null, 'worker_session' => null];
        }
    }
    if (($state['corrupt_after'] ?? PHP_INT_MAX) <= ($state['renewals'] ?? 0)) {
        $response['activity_attempt_id'] = 'foreign-attempt';
    }
    if (!$live) {
        $status = 409;
    }
} elseif (str_ends_with($path, '/status') && isset($state['cancel_requested'])) {
    $response = $state['identity'] + ['lease_owner' => 'owner', 'can_continue' => false, 'heartbeat_recorded' => false,
        'cancel_requested' => $state['cancel_requested'], 'reason' => 'activity_cancelled']
        + ($state['cancel_requested'] ? ['cancellation_acknowledgement' => ['callback_state' => 'unknown', 'request_id' => 'request',
            'root_request_id' => 'request', 'cleanup_deadline_at' => $stamp($now + 60), 'cancellation_history_event_id' => 'cancelled']] : []);
} elseif (str_ends_with($path, '/acknowledge-cancellation')) {
    $response = $state['identity'] + ['lease_owner' => 'owner', 'request_id' => $body['request_id'] ?? null, 'acknowledged' => true,
        'duplicate' => false, 'reason' => null, 'heartbeat_recorded' => false, 'history_event_id' => 'stopped'];
} elseif (str_ends_with($path, '/complete') || str_ends_with($path, '/fail')) {
    $live = !isset($state['cancel_requested']) && $now < $state['expiry'] && ($state['business_at'] === null || $now < $state['business_at'])
        && (!($state['provisional'] ?? false) || ($state['admitted'] ?? false));
    if ($live) {
        $state['outcomes'][] = $body;
        $state['closed'] = true;
        $response = ['recorded' => true, 'outcome' => str_ends_with($path, '/complete') ? 'completed' : 'failed'];
    } else {
        $status = 409;
        $response = ['task_id' => 'task', 'activity_attempt_id' => 'attempt', 'reason' => 'stale_attempt',
            'recorded' => false, 'outcome' => 'failed'];
    }
} else {
    $status = 404;
    $response = ['reason' => 'unexpected_fixture_route'];
}
rewind($handle);
ftruncate($handle, 0);
fwrite($handle, json_encode($state, JSON_THROW_ON_ERROR));
flock($handle, LOCK_UN);
fclose($handle);
if (str_ends_with($path, '/admit')) {
    usleep($state['admit_delay_micros'] ?? 0);
}
if ($renewDelay > 0) {
    usleep($renewDelay);
}
http_response_code($status);
header('Content-Type: application/json');
if (($response['poll_status'] ?? null) === 'leased'
    && ($state['delivery_count'] ?? 0) === ($state['delay_poll_delivery'] ?? null)) {
    usleep($state['poll_reply_delay_micros'] ?? 0);
}
echo $response === null ? '' : json_encode($response, JSON_THROW_ON_ERROR);
