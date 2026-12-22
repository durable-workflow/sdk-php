<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use Illuminate\Contracts\Container\Container;
use Illuminate\Redis\RedisManager;
use PDO;

/**
 * @internal Gives an activity process its own database and Redis connections.
 *
 * The process inherits the worker's open sockets, and two processes can't share
 * one connection. Closing an inherited one here would also end it for the
 * worker, so it is only set aside. The process ends without running
 * destructors, so nothing closes it later.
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

    public function __construct(private readonly Container $container)
    {
    }

    public function replace(): void
    {
        if ($this->container->resolved('db')) {
            $this->turnOffPersistentConnections();
            $database = $this->container->make('db');
            foreach ($database->getConnections() as $name => $connection) {
                if ($connection->getConfig('database') === ':memory:') {
                    continue; // Lives in this process's copied memory. There is no socket.
                }
                // The raw handles may still be closures that never connected.
                self::$setAside[] = [$connection, $connection->getRawPdo(), $connection->getRawReadPdo()];
                if ($connection->transactionLevel() > 0) {
                    // The transaction stays the worker's. Services that keep this object start outside it.
                    (function (): void {
                        $this->transactions = 0;
                    })->call($connection);
                    if ($this->container instanceof \Illuminate\Container\Container) {
                        $this->container->forgetInstance('db.transactions');
                    }
                }
                $database->purge($name);
            }
        }
        if ($this->container->resolved('redis')) {
            $this->replaceRedis($this->container->get('redis'));
        }
    }

    private function replaceRedis(mixed $redis): void
    {
        if (!$redis instanceof RedisManager) {
            return; // An application's own replacement. It can listen to ActivityProcessStarted.
        }
        // Null before the first connection, against its own docblock.
        foreach ((array) $redis->connections() as $name => $connection) {
            self::$setAside[] = $connection;
            $redis->purge($name);
        }
    }

    /** PDO hands an inherited persistent connection out again, even to a new object. */
    private function turnOffPersistentConnections(): void
    {
        $config = $this->container->make('config');
        foreach ((array) $config->get('database.connections', []) as $name => $connection) {
            if (!empty($connection['options'][PDO::ATTR_PERSISTENT])) {
                $connection['options'][PDO::ATTR_PERSISTENT] = false;
                $config->set("database.connections.{$name}", $connection);
            }
        }
    }
}
