# ============================================================
# HEAP SIZE — ideal para hosts com muita RAM
# ============================================================
JVM_OPTS="$JVM_OPTS -Xms8G"
JVM_OPTS="$JVM_OPTS -Xmx8G"

# ============================================================
# GARBAGE COLLECTOR (G1GC é o recomendado para Cassandra 4.x)
# ============================================================
JVM_OPTS="$JVM_OPTS -XX:-UseConcMarkSweepGC"
JVM_OPTS="$JVM_OPTS -XX:+UseG1GC"
JVM_OPTS="$JVM_OPTS -XX:+UseStringDeduplication"

# ============================================================
# JMX (necessário para nodetool)
# ============================================================
JVM_OPTS="$JVM_OPTS -Dcassandra.jmx.local.port=7199"
JVM_OPTS="$JVM_OPTS -Dcom.sun.management.jmxremote"
JVM_OPTS="$JVM_OPTS -Dcom.sun.management.jmxremote.port=7199"
JVM_OPTS="$JVM_OPTS -Dcom.sun.management.jmxremote.rmi.port=7199"
JVM_OPTS="$JVM_OPTS -Dcom.sun.management.jmxremote.local.only=false"
JVM_OPTS="$JVM_OPTS -Dcom.sun.management.jmxremote.authenticate=false"
JVM_OPTS="$JVM_OPTS -Dcom.sun.management.jmxremote.ssl=false"

# ============================================================
# OTIMIZAÇÕES GERAIS
# ============================================================
# Evita pausas de GC longas
JVM_OPTS="$JVM_OPTS -XX:+AlwaysPreTouch"

# Evita falhas no Docker por falta de hugepages
JVM_OPTS="$JVM_OPTS -XX:-UseTransparentHugePages"

# Melhor desempenho para grandes quantidades de RAM
JVM_OPTS="$JVM_OPTS -XX:+UseNUMA"
