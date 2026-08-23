<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\EventSourcing;

use Contempt\EventSourcing\Projection\ProjectionCheckpointStore;
use Contempt\EventSourcing\Projection\ProjectionName;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\Exception\UniqueConstraintViolationException;
use Doctrine\DBAL\Types\Types;

final readonly class DbalProjectionCheckpointStore implements ProjectionCheckpointStore
{
    public function __construct(private Connection $connection) {}

    public function position(string $projection): int
    {
        $projection = new ProjectionName($projection)->value;
        $position = $this->connection->fetchOne(
            'SELECT position FROM contempt_projection_checkpoints WHERE projection = ?',
            [$projection],
            [Types::STRING],
        );

        if ($position === false) {
            return 0;
        }

        return self::storedPosition($position);
    }

    public function advance(string $projection, int $expectedPosition, int $newPosition): bool
    {
        $projection = new ProjectionName($projection)->value;

        if ($expectedPosition < 0 || $newPosition <= $expectedPosition) {
            throw new \InvalidArgumentException('Projection checkpoint advancement must be positive and monotonic.');
        }

        if ($expectedPosition === 0) {
            try {
                $this->connection->insert('contempt_projection_checkpoints', [
                    'projection' => $projection,
                    'position' => $newPosition,
                ], [
                    'projection' => Types::STRING,
                    'position' => Types::BIGINT,
                ]);

                return true;
            } catch (UniqueConstraintViolationException) {
                return false;
            }
        }

        $affected = $this->connection->executeStatement(
            'UPDATE contempt_projection_checkpoints SET position = ? WHERE projection = ? AND position = ?',
            [$newPosition, $projection, $expectedPosition],
            [Types::BIGINT, Types::STRING, Types::BIGINT],
        );

        if ($affected < 0 || $affected > 1) {
            throw new \UnexpectedValueException('Checkpoint compare-and-swap affected an invalid number of rows.');
        }

        return $affected === 1;
    }

    private static function storedPosition(mixed $value): int
    {
        if (!\is_int($value) && (!\is_string($value) || preg_match('/^[1-9][0-9]*$/D', $value) !== 1)) {
            throw new \UnexpectedValueException('Stored projection checkpoint must be a positive integer.');
        }

        $position = (int) $value;

        if ($position < 1) {
            throw new \UnexpectedValueException('Stored projection checkpoint overflowed.');
        }

        return $position;
    }
}
