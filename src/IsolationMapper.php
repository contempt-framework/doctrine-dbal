<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL;

use Contempt\Contracts\Transaction\IsolationLevel;
use Doctrine\DBAL\TransactionIsolationLevel;

final class IsolationMapper
{
    public static function toDoctrine(IsolationLevel $level): TransactionIsolationLevel
    {
        return match ($level) {
            IsolationLevel::ReadUncommitted => TransactionIsolationLevel::READ_UNCOMMITTED,
            IsolationLevel::ReadCommitted => TransactionIsolationLevel::READ_COMMITTED,
            IsolationLevel::RepeatableRead => TransactionIsolationLevel::REPEATABLE_READ,
            IsolationLevel::Serializable => TransactionIsolationLevel::SERIALIZABLE,
        };
    }
}
