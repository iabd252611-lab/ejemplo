# Guía: Apache Hive 4.2.0 + Hadoop 3.4.1 en Google Colab (Java 21)

## Resumen

Esta guía resuelve los puntos solicitados para una práctica de Big Data en Colab:

1. Instalación en entorno Ubuntu (Google Colab).
2. Configuración **exclusiva con Java 21** y variable `JAVA_HOME` correcta.
3. Instalación de **Hadoop 3.4.1** (recomendado para Hive 4.x).
4. Instalación de **Apache Hive 4.2.0**.
5. Inicialización del Metastore embebido con Derby mediante `schematool`.
6. Ejecución de consultas usando **Beeline (JDBC)**, no el CLI clásico.
7. Prueba de funcionamiento con creación de tabla, inserción y validación de persistencia.

---

## Bloques de código (celdas listas para Colab)

> Ejecuta las celdas en orden.

### 1) Instalación de Java 21, utilidades y descarga de Hadoop/Hive

```bash
%%bash
set -euo pipefail

# 1) Dependencias base
apt-get update -y
apt-get install -y openjdk-21-jdk-headless wget tar procps net-tools

# 2) Variables globales de versión
HADOOP_VERSION=3.4.1
HIVE_VERSION=4.2.0

# 3) Rutas de instalación
mkdir -p /opt
cd /opt

# 4) Descargar y descomprimir Hadoop
if [ ! -d "/opt/hadoop-${HADOOP_VERSION}" ]; then
  wget -q "https://downloads.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz"
  tar -xzf "hadoop-${HADOOP_VERSION}.tar.gz"
fi

# 5) Descargar y descomprimir Hive
if [ ! -d "/opt/apache-hive-${HIVE_VERSION}-bin" ]; then
  wget -q "https://downloads.apache.org/hive/hive-${HIVE_VERSION}/apache-hive-${HIVE_VERSION}-bin.tar.gz"
  tar -xzf "apache-hive-${HIVE_VERSION}-bin.tar.gz"
fi

# 6) Crear enlaces simbólicos estables
ln -sfn "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop
ln -sfn "/opt/apache-hive-${HIVE_VERSION}-bin" /opt/hive

# 7) Export persistente para sesión y futuras celdas
cat >/etc/profile.d/bigdata_env.sh <<'ENVEOF'
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export HADOOP_HOME=/opt/hadoop
export HIVE_HOME=/opt/hive
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export PATH=$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$HIVE_HOME/bin:$PATH
ENVEOF

chmod +x /etc/profile.d/bigdata_env.sh

# 8) Cargar entorno en la celda actual
source /etc/profile.d/bigdata_env.sh

# 9) Verificación
java -version
hadoop version | head -n 1
hive --version | head -n 1
```

### 2) Configuración mínima de Hadoop (modo local/pseudo-distribuido ligero)

```bash
%%bash
set -euo pipefail
source /etc/profile.d/bigdata_env.sh

mkdir -p /tmp/hadoop-${USER}/dfs/name
mkdir -p /tmp/hadoop-${USER}/dfs/data

cat > "$HADOOP_CONF_DIR/core-site.xml" <<'EOF_CORE'
<?xml version="1.0"?>
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>file:///</value>
  </property>
</configuration>
EOF_CORE

cat > "$HADOOP_CONF_DIR/hdfs-site.xml" <<'EOF_HDFS'
<?xml version="1.0"?>
<configuration>
  <property>
    <name>dfs.replication</name>
    <value>1</value>
  </property>
</configuration>
EOF_HDFS

# Asegurar JAVA_HOME en entorno Hadoop
sed -i "s|^# export JAVA_HOME=.*|export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64|" "$HADOOP_CONF_DIR/hadoop-env.sh"

echo "Configuración Hadoop aplicada"
```

### 3) Configuración de Hive 4.2.0 con Metastore embebido Derby

```bash
%%bash
set -euo pipefail
source /etc/profile.d/bigdata_env.sh

mkdir -p /opt/hive/conf

cat > "$HIVE_HOME/conf/hive-site.xml" <<'EOF_HIVE'
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <!-- Metastore embebido Derby -->
  <property>
    <name>javax.jdo.option.ConnectionURL</name>
    <value>jdbc:derby:;databaseName=/opt/hive/metastore_db;create=true</value>
  </property>
  <property>
    <name>javax.jdo.option.ConnectionDriverName</name>
    <value>org.apache.derby.jdbc.EmbeddedDriver</value>
  </property>
  <property>
    <name>datanucleus.schema.autoCreateAll</name>
    <value>false</value>
  </property>

  <!-- Warehouse local para tablas administradas -->
  <property>
    <name>hive.metastore.warehouse.dir</name>
    <value>/opt/hive/warehouse</value>
  </property>

  <!-- HiveServer2 para conexión Beeline -->
  <property>
    <name>hive.server2.thrift.port</name>
    <value>10000</value>
  </property>
  <property>
    <name>hive.server2.thrift.bind.host</name>
    <value>127.0.0.1</value>
  </property>

  <!-- Evita problema de columnas en metastore durante validaciones -->
  <property>
    <name>hive.metastore.schema.verification</name>
    <value>true</value>
  </property>
</configuration>
EOF_HIVE

mkdir -p /opt/hive/warehouse

# Inicialización de esquema del metastore Derby
schematool -dbType derby -initSchema
```

### 4) Levantar HiveServer2 y validar conexión con Beeline

```bash
%%bash
set -euo pipefail
source /etc/profile.d/bigdata_env.sh

# Inicia HS2 en segundo plano
nohup hiveserver2 > /tmp/hiveserver2.log 2>&1 &
sleep 15

# Verifica puerto 10000 escuchando
netstat -ltnp | rg 10000 || (echo "HiveServer2 no inició correctamente" && tail -n 80 /tmp/hiveserver2.log && exit 1)

# Consulta simple por JDBC con Beeline
beeline -u 'jdbc:hive2://127.0.0.1:10000/default' -n '' -p '' -e 'SHOW DATABASES;'
```

### 5) Prueba de funcionamiento + persistencia (creación de tabla e inserciones)

```bash
%%bash
set -euo pipefail
source /etc/profile.d/bigdata_env.sh

cat > /tmp/test_hive_persistencia.sql <<'EOF_SQL'
CREATE DATABASE IF NOT EXISTS laboratorio;
USE laboratorio;

CREATE TABLE IF NOT EXISTS ventas_demo (
  id INT,
  producto STRING,
  cantidad INT
)
STORED AS ORC;

INSERT INTO ventas_demo VALUES
(1,'teclado',2),
(2,'mouse',5),
(3,'monitor',1);

SELECT COUNT(*) AS total_filas FROM ventas_demo;
SELECT * FROM ventas_demo ORDER BY id;
EOF_SQL

# Ejecución 1: crear y poblar
beeline -u 'jdbc:hive2://127.0.0.1:10000/default' -n '' -p '' -f /tmp/test_hive_persistencia.sql

# Ejecución 2 (nueva sesión): validar persistencia en metastore + warehouse
beeline -u 'jdbc:hive2://127.0.0.1:10000/default' -n '' -p '' -e "USE laboratorio; SELECT COUNT(*) AS total_filas_post_reconexion FROM ventas_demo;"
```

---

## Explicación técnica

### ¿Por qué Beeline y no el CLI clásico?

- En Hive moderno, el flujo recomendado es **cliente JDBC (Beeline) → HiveServer2**.
- Beeline ofrece compatibilidad con autenticación, sesiones remotas, integración con herramientas BI y el modelo de ejecución actual de Hive.
- El CLI antiguo (`hive` shell tradicional) quedó desaconsejado para operación estándar, especialmente en despliegues donde se busca separación cliente-servidor.

### ¿Cómo gestiona metadatos el Metastore en Hive 4.2.0?

- El **Metastore** almacena definición de bases, tablas, columnas, particiones, ubicaciones y estadísticas.
- Con Derby embebido (`jdbc:derby:...`), el catálogo queda en un almacenamiento local (aquí `/opt/hive/metastore_db`).
- `schematool -dbType derby -initSchema` crea el esquema interno versionado del metastore (tablas `TBLS`, `DBS`, `SDS`, etc.) alineado con Hive 4.2.0.
- Al reconectar por Beeline, las tablas siguen disponibles porque su definición persiste en el metastore y los datos en el warehouse (`/opt/hive/warehouse`).

---

## Prueba de funcionamiento (script SQL solicitado)

```sql
CREATE DATABASE IF NOT EXISTS laboratorio;
USE laboratorio;

CREATE TABLE IF NOT EXISTS ventas_demo (
  id INT,
  producto STRING,
  cantidad INT
)
STORED AS ORC;

INSERT INTO ventas_demo VALUES
(1,'teclado',2),
(2,'mouse',5),
(3,'monitor',1);

SELECT COUNT(*) AS total_filas FROM ventas_demo;
SELECT * FROM ventas_demo ORDER BY id;
```

> Verificación de persistencia: abrir una nueva sesión Beeline y ejecutar:

```sql
USE laboratorio;
SELECT COUNT(*) AS total_filas_post_reconexion FROM ventas_demo;
```
