<?php
// Dev-only token endpoint for the crabkit demo (keys: devkey / secret, as `crabkit --dev`).
declare(strict_types=1);
header('Content-Type: application/json');

$room = preg_replace('/[^A-Za-z0-9_\-]/', '', $_GET['room'] ?? 'demo') ?: 'demo';
$name = trim((string)($_GET['name'] ?? '')) ?: 'guest';
$identity = substr(preg_replace('/[^A-Za-z0-9_\-]/', '', $name) ?: 'guest', 0, 32) . '-' . bin2hex(random_bytes(3));

function b64url(string $s): string { return rtrim(strtr(base64_encode($s), '+/', '-_'), '='); }

$now = time();
$claims = [
    'iss' => 'devkey', 'sub' => $identity, 'name' => $name,
    'nbf' => $now - 10, 'exp' => $now + 6 * 3600,
    'video' => ['roomJoin' => true, 'room' => $room, 'canPublish' => true, 'canSubscribe' => true, 'canPublishData' => true],
];
$h = b64url(json_encode(['alg' => 'HS256', 'typ' => 'JWT']));
$p = b64url(json_encode($claims));
$sig = b64url(hash_hmac('sha256', "$h.$p", 'secret', true));
echo json_encode(['token' => "$h.$p.$sig", 'identity' => $identity, 'url' => getenv('CRABKIT_URL') ?: 'wss://crabkit.test']);
