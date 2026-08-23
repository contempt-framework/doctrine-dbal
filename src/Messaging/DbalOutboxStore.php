<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\Messaging;

use Contempt\Core\Identity\Uuid;
use Contempt\Messaging\Delivery\DeliveryFailure;
use Contempt\Messaging\Delivery\OutboxBatch;
use Contempt\Messaging\Delivery\OutboxClaim;
use Contempt\Messaging\Delivery\OutboxMessage;
use Contempt\Messaging\Delivery\OutboxStore;
use Contempt\Messaging\Envelope\Envelope;
use Contempt\Messaging\Envelope\MessageHeaders;
use Contempt\Messaging\Envelope\MessageId;
use Contempt\Messaging\Envelope\MessageTypeRegistry;
use Contempt\Messaging\Retry\RetryDisposition;
use Contempt\Messaging\Transport\OutboundEnvelope;
use Contempt\Serializer\SerializationFormat;
use Contempt\Serializer\Serializer;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\Types\Types;
use Psr\Clock\ClockInterface;

final readonly class DbalOutboxStore implements OutboxStore
{
    public function __construct(
        private Connection $connection,
        private Serializer $serializer,
        private MessageTypeRegistry $messageTypes,
        private ClockInterface $clock,
    ) {}

    #[\Override]
    public function append(OutboxMessage $message): void
    {
        $this->guardTransaction();

        if ($message->attempt !== 1) {
            throw new \InvalidArgumentException('A newly appended outbox message must start at attempt one.');
        }

        $envelope = $message->outbound->envelope;
        $type = $this->messageTypes->typeFor($envelope->message::class);
        $headers = $envelope->headers
            ->with('message_id', (string) $envelope->id)
            ->with('message_type', $type)
            ->with('schema_version', 1)
            ->with('attempt', 1);
        $now = $this->utc($this->clock->now());

        $this->connection->insert('contempt_outbox', [
            'message_id' => (string) $envelope->id,
            'destination' => $message->outbound->destination,
            'message_type' => $type,
            'payload' => $this->serializer->serialize($envelope->message, SerializationFormat::Json),
            'headers' => $headers->all(),
            'attempt' => 1,
            'status' => 'pending',
            'available_at' => $now,
            'created_at' => $now,
        ], [
            'message_id' => Types::GUID,
            'destination' => Types::STRING,
            'message_type' => Types::STRING,
            'payload' => Types::TEXT,
            'headers' => Types::JSON,
            'attempt' => Types::INTEGER,
            'status' => Types::STRING,
            'available_at' => Types::DATETIME_IMMUTABLE,
            'created_at' => Types::DATETIME_IMMUTABLE,
        ]);
    }

    #[\Override]
    public function claim(OutboxClaim $claim): OutboxBatch
    {
        $this->guardTransaction();
        $claimedAt = $this->utc($claim->claimedAt);
        $claimedUntil = $this->addMilliseconds($claimedAt, $claim->lease->toMilliseconds());
        $leaseId = Uuid::v7()->toString();
        $sql = \sprintf(
            "SELECT message_id FROM contempt_outbox
             WHERE status IN ('pending', 'retry')
               AND available_at <= ?
               AND (claimed_until IS NULL OR claimed_until <= ?)
             ORDER BY created_at, message_id
             LIMIT %d",
            $claim->limit,
        );
        $ids = $this->connection->fetchFirstColumn(
            $sql,
            [$claimedAt, $claimedAt],
            [Types::DATETIME_IMMUTABLE, Types::DATETIME_IMMUTABLE],
        );
        $claimedIds = [];

        foreach ($ids as $id) {
            if (!\is_string($id)) {
                throw new \UnexpectedValueException('The outbox message_id column must contain strings.');
            }

            $affected = $this->connection->executeStatement(
                "UPDATE contempt_outbox
                 SET claimed_by = ?, claim_token = ?, claimed_until = ?
                 WHERE message_id = ?
                   AND status IN ('pending', 'retry')
                   AND available_at <= ?
                   AND (claimed_until IS NULL OR claimed_until <= ?)",
                [$claim->workerId, $leaseId, $claimedUntil, $id, $claimedAt, $claimedAt],
                [Types::STRING, Types::GUID, Types::DATETIME_IMMUTABLE, Types::GUID, Types::DATETIME_IMMUTABLE, Types::DATETIME_IMMUTABLE],
            );

            if ($affected === 1) {
                $claimedIds[] = $id;
            }
        }

        $messages = [];

        foreach ($claimedIds as $id) {
            $row = $this->connection->fetchAssociative(
                'SELECT message_id, destination, message_type, payload, headers, attempt FROM contempt_outbox WHERE message_id = ? AND claim_token = ?',
                [$id, $leaseId],
                [Types::GUID, Types::GUID],
            );

            if ($row === false) {
                throw new StaleOutboxLease(\sprintf('Claimed outbox message %s disappeared before hydration.', $id));
            }

            $messages[] = $this->hydrate($row);
        }

        return new OutboxBatch($leaseId, $messages);
    }

    #[\Override]
    public function markPublished(MessageId $id, string $leaseId): void
    {
        $this->guardTransaction();
        $affected = $this->connection->executeStatement(
            "UPDATE contempt_outbox
             SET status = 'published', published_at = ?, claimed_by = NULL, claim_token = NULL, claimed_until = NULL
             WHERE message_id = ? AND claim_token = ? AND status IN ('pending', 'retry')",
            [$this->utc($this->clock->now()), (string) $id, $leaseId],
            [Types::DATETIME_IMMUTABLE, Types::GUID, Types::GUID],
        );
        $this->guardLeaseUpdate($affected, $id, $leaseId);
    }

    #[\Override]
    public function markFailed(MessageId $id, string $leaseId, DeliveryFailure $failure): void
    {
        $this->guardTransaction();
        $status = $failure->decision->disposition === RetryDisposition::Retry ? 'retry' : 'dead_letter';
        $availableAt = $failure->nextAttemptAt ?? $failure->failedAt;
        $affected = $this->connection->executeStatement(
            'UPDATE contempt_outbox
             SET status = ?, attempt = attempt + 1, available_at = ?, failure_type = ?, failure_message = ?, failed_at = ?,
                 claimed_by = NULL, claim_token = NULL, claimed_until = NULL
             WHERE message_id = ? AND claim_token = ? AND status IN (\'pending\', \'retry\')',
            [
                $status,
                $availableAt,
                $failure->failure->type,
                $failure->failure->message,
                $failure->failedAt,
                (string) $id,
                $leaseId,
            ],
            [
                Types::STRING,
                Types::DATETIME_IMMUTABLE,
                Types::STRING,
                Types::STRING,
                Types::DATETIME_IMMUTABLE,
                Types::GUID,
                Types::GUID,
            ],
        );
        $this->guardLeaseUpdate($affected, $id, $leaseId);
    }

    /** @param array<string, mixed> $row */
    private function hydrate(array $row): OutboxMessage
    {
        foreach (['message_id', 'destination', 'message_type', 'payload', 'headers', 'attempt'] as $column) {
            if (!\array_key_exists($column, $row)) {
                throw new \UnexpectedValueException(\sprintf('Outbox row is missing column %s.', $column));
            }
        }

        if (!\is_string($row['message_id'])
            || !\is_string($row['destination'])
            || !\is_string($row['message_type'])
            || !\is_string($row['payload'])
            || !\is_string($row['headers'])
            || (!\is_int($row['attempt']) && !\is_string($row['attempt']))
        ) {
            throw new \UnexpectedValueException('Outbox row contains invalid scalar column types.');
        }

        $headerValues = json_decode($row['headers'], true, 32, JSON_THROW_ON_ERROR);

        if (!\is_array($headerValues)) {
            throw new \UnexpectedValueException('Outbox headers must decode to an object.');
        }

        $headerMap = [];

        foreach ($headerValues as $name => $value) {
            if (!\is_string($name)) {
                throw new \UnexpectedValueException('Outbox header names must be strings.');
            }

            $headerMap[$name] = $value;
        }

        $headers = new MessageHeaders($headerMap);
        $class = $this->messageTypes->classFor($row['message_type']);
        $message = $this->serializer->deserialize($row['payload'], $class, SerializationFormat::Json);
        $id = MessageId::fromString($row['message_id']);

        return new OutboxMessage(
            new OutboundEnvelope(new Envelope($id, $message, $headers), $row['destination']),
            (int) $row['attempt'],
        );
    }

    private function guardTransaction(): void
    {
        if (!$this->connection->isTransactionActive()) {
            throw new \LogicException('Outbox operations must enlist in an active application transaction.');
        }
    }

    private function guardLeaseUpdate(int|string $affected, MessageId $id, string $leaseId): void
    {
        if ((int) $affected !== 1) {
            throw new StaleOutboxLease(\sprintf('Outbox lease %s no longer owns message %s.', $leaseId, $id));
        }
    }

    private function utc(\DateTimeImmutable $time): \DateTimeImmutable
    {
        return $time->setTimezone(new \DateTimeZone('UTC'));
    }

    private function addMilliseconds(\DateTimeImmutable $time, int $milliseconds): \DateTimeImmutable
    {
        $maximum = new \DateTimeImmutable('9999-12-31T23:59:59.999Z');
        $seconds = intdiv($milliseconds, 1000);

        if ($seconds > $maximum->getTimestamp() - $time->getTimestamp()) {
            return $maximum;
        }

        return $time
            ->modify(\sprintf('+%d seconds', $seconds))
            ->modify(\sprintf('+%d milliseconds', $milliseconds % 1000));
    }
}
