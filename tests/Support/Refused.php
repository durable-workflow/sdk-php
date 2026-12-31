<?php

declare(strict_types=1);

/** Without a namespace, so that the Server records the failure type `Refused`, as with every other SDK. */
final class Refused extends RuntimeException
{
}
