--TEST--
A fatal error while RdKafka::newAdminOptions() creates the object does not leak the rd_kafka_AdminOptions_t
--SKIPIF--
<?php
if (getenv('USE_ZEND_ALLOC') === '0' && getenv('USE_TRACKED_ALLOC') !== '1') {
    die('skip memory_limit is not enforced without the Zend memory manager');
}
--FILE--
<?php
$conf = new RdKafka\Conf();
$conf->set('log_level', '0');
$producer = new RdKafka\Producer($conf);

$calls = 50000;
$kept = array_fill(0, $calls, null);
ini_set('memory_limit', (string) (memory_get_usage(true) + 1024 * 1024));

for ($i = 0; $i < $calls; $i++) {
    $kept[$i] = $producer->newAdminOptions(RD_KAFKA_ADMIN_OP_CREATETOPICS);
}

echo "not reached\n";

?>
--EXPECTF--
Fatal error: Allowed memory size of %d bytes exhausted%s(tried to allocate %d bytes) in %s on line %d
