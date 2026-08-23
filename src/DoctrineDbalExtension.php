<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL;

use Contempt\Compiler\Extension\PackageExtension;

final readonly class DoctrineDbalExtension extends PackageExtension
{
    protected function package(): string
    {
        return 'contempt/doctrine-dbal';
    }
}
