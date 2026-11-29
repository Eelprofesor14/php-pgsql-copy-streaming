<?php
declare(strict_types=1);

/**
 * Streaming PostgreSQL COPY FROM STDIN Ingestion Helper (PHP 8.2–8.4+)
 * Companion implementation for PHP Architect feature:
 * "Eliminating Bulk Ingestion Bottlenecks: Streaming PostgreSQL COPY FROM STDIN in PHP Backends"
 */
final class PgCopyStreamer
{
    public function __construct(
        private readonly PDO $pdo,
        private readonly int $batchSize = 5000
    ) {}

    /**
     * Streams rows from any Generator/Iterator directly into PostgreSQL via COPY FROM STDIN
     * with O(1) PHP memory overhead.
     *
     * @param string $table Target table name (validated identifier)
     * @param list<string> $columns Ordered column names
     * @param iterable<list<scalar|null>> $rows Row generator
     * @return int Total rows streamed
     */
    public function copyFromIterable(string $table, array $columns, iterable $rows): int
    {
        if (!preg_match('/^[a-zA-Z_][a-zA-Z0-9_]*$/', $table)) {
            throw new InvalidArgumentException("Invalid table identifier: {$table}");
        }

        $colList = implode(', ', array_map(static function (string $col): string {
            if (!preg_match('/^[a-zA-Z_][a-zA-Z0-9_]*$/', $col)) {
                throw new InvalidArgumentException("Invalid column identifier: {$col}");
            }
            return $col;
        }, $columns));

        $buffer = [];
        $total = 0;

        foreach ($rows as $row) {
            $buffer[] = $this->formatTabRow($row);
            $total++;

            if (count($buffer) >= $this->batchSize) {
                $this->flush($table, $colList, $buffer);
                $buffer = [];
            }
        }

        if ($buffer !== []) {
            $this->flush($table, $colList, $buffer);
        }

        return $total;
    }

    /** @param list<scalar|null> $row */
    private function formatTabRow(array $row): string
    {
        $escaped = array_map(static function ($val): string {
            if ($val === null) {
                return '\\N';
            }
            $str = (string) $val;
            return str_replace(["\\", "\t", "\n", "\r"], ["\\\\", "\\t", "\\n", "\\r"], $str);
        }, $row);

        return implode("\t", $escaped) . "\n";
    }

    /** @param list<string> $lines */
    private function flush(string $table, string $colList, array $lines): void
    {
        $ok = $this->pdo->pgsqlCopyFromArray(
            "{$table} ({$colList})",
            $lines,
            "\t",
            '\\N'
        );
        if ($ok === false) {
            throw new RuntimeException("PostgreSQL COPY FROM STDIN failed for table {$table}");
        }
    }
}
