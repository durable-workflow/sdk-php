<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Symfony;

/**
 * @internal Gives an activity process its own Doctrine connections.
 *
 * The process inherits the worker's open sockets, and two processes can't share
 * one connection. Closing an inherited one here would also end it for the
 * worker, so its native handle is only set aside. The process ends without
 * running destructors, so nothing closes it later.
 */
final class InheritedConnections
{
    /**
     * Keeps the handles alive until the process ends. Nothing reads them.
     *
     * @var list<mixed>
     * @phpstan-ignore property.onlyWritten
     */
    private static array $setAside = [];

    public static function replace(object $doctrine): void
    {
        if (!method_exists($doctrine, 'getConnections')) {
            return;
        }
        foreach ($doctrine->getConnections() as $connection) {
            if (!$connection->isConnected() || ($connection->getParams()['memory'] ?? false)) {
                continue;
            }
            self::$setAside[] = $connection->getNativeConnection();
            // Forgets the handle and any open transaction, which stays the worker's.
            // Doctrine connects again on the next query.
            $connection->close();
        }
    }
}
