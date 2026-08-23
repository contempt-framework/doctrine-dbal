<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\Exception;

final class TransactionCleanupFailed extends \RuntimeException
{
    public function __construct(
        public readonly \Throwable $primary,
        public readonly \Throwable $cleanup,
    ) {
        parent::__construct(
            \sprintf(
                'Doctrine transaction failed with %s and restoring connection state failed with %s.',
                $primary::class,
                $cleanup::class,
            ),
            0,
            $primary,
        );
    }
}
