

# Sistema de Recomendación en Tiempo Real

[![DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/AmirJlr/RealTimeRecSys)

**Idiomas**: Inglés | [فارسی](#فارسی)

Un motor de recomendación completo de extremo a extremo que proporciona tanto clasificaciones en tiempo real como información analítica histórica.

## 🚀 Pila Tecnológica
- **Streaming**: Spark Structured Streaming 4.0, Kafka (Redpanda)
- **Almacenamiento**: PostgreSQL (Datos Calientes), ClickHouse (OLAP/Analítica), Elasticsearch (Observabilidad)
- **Orquestación**: Airflow 3.0
- **Servicio**: FastAPI
- **Infraestructura**: Docker & Docker Compose

## 🏗️ Estructura del Proyecto
```text
├── airflow/            # DAGs for aggregations, maintenance, and monitoring
├── api/                # FastAPI application (Real-time & Analytics routes)
├── docker/             # Dockerfiles and specialized compose files
├── kafka/              # Producer scripts and Kafka Connect configurations
├── postgres/           # Database initialization scripts
├── spark/              # Spark Streaming application and notebooks
├── config.py           # Centralized configuration management
└── .env                # Environment variables (Credentials & Hosts)
```

## 📚 Documentación
- **DeepWiki**: https://deepwiki.com/AmirJlr/RealTimeRecSys

## 🔄 Flujo de Trabajo
![Pipeline (Español)](Pipeline_en.png)

```text
[Eventos de Usuario] → [Redpanda]
      │
      ├─► [Spark Streaming] ──► [PostgreSQL]  ───┐
      │     (Clasificaciones en Tiempo Real)    │
      │                                          │
      ├─► [Kafka Connect]   ──► [ClickHouse]  ───├────► [FastAPI] ──► [Usuario Final]
      │     (Registro de Eventos)      (Analítica) │
      │                                          │
      └─► [Kafka Connect] ──► [Elasticsearch] ───┘
            (Observabilidad)        (Panel)
```

## ⚙️ Características Clave
- **Servicio de Doble Vía**: FastAPI sirve recomendaciones en tiempo real desde PostgreSQL y analíticas por lotes (top artículos/categorías) desde ClickHouse.
- **Operaciones Automatizadas**: Airflow gestiona el ciclo de vida de los datos, desde agregaciones diarias hasta monitoreo de la salud del sistema.


## 🛠️ Inicio Rápido

1. **Configurar el Entorno**
   Crea un archivo `.env` en el directorio raíz basado en las credenciales del proyecto.

2. **Iniciar la Infraestructura**
   Para asegurarte de que todas las variables de entorno se carguen correctamente desde el archivo `.env` raíz, utiliza el flag `--env-file`:

   **Desde la Raíz del Proyecto:**
   ```bash
   docker compose --env-file .env -f docker/compose-clickhouse.yml -f docker/compose-elastic.yml -f docker/compose-redpanda.yml -f docker/compose-spark.yml -f docker/compose-airflow.yml up -d
   ```

   **Desde la carpeta `docker/`:**
   ```bash
   cd docker
   docker compose --env-file ../.env -f compose-redpanda.yml -f compose-spark.yml -f compose-airflow.yml -f compose-clickhouse.yml -f compose-elastic.yml up -d
   ```

3. **Acceder a los Servicios**
   - **Panel de FastAPI**: [http://localhost:8181](http://localhost:8181)
   - **Documentación de la API**: [http://localhost:8181/docs](http://localhost:8181/docs)
   - **Airflow**: [http://localhost:8080](http://localhost:8080) (airflow/airflow)
   - **Consola de Redpanda**: [http://localhost:9100](http://localhost:9100)
   - **Maestro de Spark**: [http://localhost:9080](http://localhost:9080)

4. **Configurar Conexiones de Airflow**
   Para habilitar DAGs de mantenimiento como [recommender_maintenance.py](file:///c:/Users/AmiR/OneDrive/Desktop/DataEng/sample-projects/RealTimeRecSys/airflow/dags/recommender_maintenance.py), debes crear una conexión de Postgres en la interfaz de Airflow (`Admin -> Connections`):

   - **Connection Id**: `postgres_rec`
   - **Connection Type**: `Postgres`
   - **Host**: `postgres` (de `POSTGRES_HOST`)
   - **Database**: `recommendation_db` (de `POSTGRES_DB`)
   - **Login**: (de `POSTGRES_USER`)
   - **Password**: (de `POSTGRES_PASSWORD`)
   - **Port**: `5432` (de `POSTGRES_PORT`)

## 📊 Endpoints de la API
- `GET /recommendations`: Top artículos personalizados en tiempo real (Postgres).
- `GET /analytics/top-items`: Top artículos históricos (ClickHouse).
- `GET /analytics/top-categories`: Categorías populares a lo largo del tiempo (ClickHouse).

---

# فارسی

<div dir="rtl">

Un motor de recomendación integrado que proporciona tanto clasificaciones en tiempo real como información analítica.

## 🚀 Pila Tecnológica
- **Streaming**: Spark Structured Streaming 4.0, Kafka (Redpanda)
- **Almacenamiento**: PostgreSQL (Datos Calientes/Hot), ClickHouse (OLAP/Analítica), Elasticsearch (Observabilidad)
- **Orquestación**: Airflow 3.0
- **Servicio**: FastAPI
- **Infraestructura**: Docker y Docker Compose

## 🏗️ Estructura del Proyecto
```text
├── airflow/            # DAGs for aggregations, maintenance, and monitoring
├── api/                # FastAPI application (Real-time & Analytics routes)
├── docker/             # Dockerfiles and specialized compose files
├── kafka/              # Producer scripts and Kafka Connect configurations
├── postgres/           # Database initialization scripts
├── spark/              # Spark Streaming application and notebooks
├── config.py           # Centralized configuration management
└── .env                # Environment variables (Credentials & Hosts)
```

## 📚 Documentación
- **DeepWiki**: https://deepwiki.com/AmirJlr/RealTimeRecSys

## 🔄 Flujo de Trabajo
![Pipeline (Español)](Pipeline_fa.png)

```text
[Eventos de Usuario] → [Redpanda]
      │
      ├─► [Spark Streaming] ──► [PostgreSQL]  ───┐
      │     (Clasificaciones en Tiempo Real)    │
      │                                          │
      ├─► [Kafka Connect]   ──► [ClickHouse]  ───├────► [FastAPI] ──► [Usuario Final]
      │     (Registro de Eventos)      (Analítica) │
      │                                          │
      └─► [Kafka Connect] ──► [Elasticsearch] ───┘
            (Observabilidad)        (Panel)
```

## ⚙️ Características Clave
- **Servicio de Doble Vía**: FastAPI sirve recomendaciones en tiempo real desde PostgreSQL y analíticas por lotes (top artículos/categorías) desde ClickHouse.
- **Operaciones Automatizadas**: Airflow gestiona el ciclo de vida de los datos, desde agregaciones diarias hasta monitoreo de la salud del sistema.

## 🛠️ Inicio Rápido

1. **Configurar el Entorno**
   Crea un archivo `.env` en la raíz del proyecto basado en las credenciales del proyecto.


2. **Iniciar la Infraestructura**
   Para que todas las variables de entorno se carguen correctamente desde el archivo `.env` de la raíz, utiliza el flag `--env-file`:

   **Desde la Raíz del Proyecto:**
   ```bash
   docker compose --env-file .env -f docker/compose-clickhouse.yml -f docker/compose-elastic.yml -f docker/compose-redpanda.yml -f docker/compose-spark.yml -f docker/compose-airflow.yml up -d
   ```

   **Desde la carpeta `docker/`:**
   ```bash
   cd docker
   docker compose --env-file ../.env -f compose-redpanda.yml -f compose-spark.yml -f compose-airflow.yml -f compose-clickhouse.yml -f compose-elastic.yml up -d
   ```

3. **Acceder a los Servicios**
   - **Panel de FastAPI**: [http://localhost:8181](http://localhost:8181)
   - **Documentación de la API**: [http://localhost:8181/docs](http://localhost:8181/docs)
   - **Airflow**: [http://localhost:8080](http://localhost:8080) (airflow/airflow)
   - **Consola de Redpanda**: [http://localhost:9100](http://localhost:9100)
   - **Maestro de Spark**: [http://localhost:9080](http://localhost:9080)

4. **Configurar Conexiones de Airflow**
   Para habilitar DAGs de mantenimiento como [recommender_maintenance.py](file:///c:/Users/AmiR/OneDrive/Desktop/DataEng/sample-projects/RealTimeRecSys/airflow/dags/recommender_maintenance.py), debes crear una conexión de Postgres en la interfaz de Airflow (`Admin -> Connections`):

   - **Connection Id**: `postgres_rec`
   - **Connection Type**: `Postgres`
   - **Host**: `postgres` (de `POSTGRES_HOST`)
   - **Database**: `recommendation_db` (de `POSTGRES_DB`)
   - **Login**: (de `POSTGRES_USER`)
   - **Password**: (de `POSTGRES_PASSWORD`)
   - **Port**: `5432` (de `POSTGRES_PORT`)

## 📊 Endpoints de la API
- `GET /recommendations`: Top artículos personalizados en tiempo real (Postgres).
- `GET /analytics/top-items`: Top artículos históricos (ClickHouse).
- `GET /analytics/top-categories`: Categorías populares a lo largo del tiempo (ClickHouse).

</div>
