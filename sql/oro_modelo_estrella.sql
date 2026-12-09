-- Proyecto Aruba: modelo estrella de la capa oro (generado por scripts/22_lago_oro.py; no editar a mano)
-- Dialecto MySQL 8 (probado en MySQL 8.4 con los datos cargados: scripts/24_oro_a_mysql.py).
-- Dimensiones primero, hechos después (por las claves foráneas).

-- dimensión conformada; grano: un día; 3.287 filas
CREATE TABLE dim_fecha (
  fecha_sk INT NOT NULL,
  fecha DATE,
  anio INT,
  trimestre INT,
  mes INT,
  nombre_mes VARCHAR(255),
  anio_mes VARCHAR(255),
  mes_sk INT,
  dia INT,
  dia_semana INT,
  nombre_dia VARCHAR(255),
  anio_iso INT,
  semana_iso INT,
  semana_etiqueta VARCHAR(255),
  es_fin_de_semana BOOLEAN,
  es_festivo BOOLEAN,
  nombre_festivo VARCHAR(255),
  es_laborable BOOLEAN,
  temporada VARCHAR(255),
  PRIMARY KEY (fecha_sk)
);

-- dimensión; grano: un mes (resumen conformado de dim_fecha); 108 filas
CREATE TABLE dim_mes (
  mes_sk INT NOT NULL,
  anio INT,
  trimestre INT,
  mes INT,
  nombre_mes VARCHAR(255),
  anio_mes VARCHAR(255),
  dias BIGINT,
  dias_temporada_alta BIGINT,
  dias_festivos BIGINT,
  PRIMARY KEY (mes_sk)
);

-- dimensión conformada; grano: una hora del día; 25 filas
CREATE TABLE dim_hora (
  hora_sk INT NOT NULL,
  hora INT,
  etiqueta VARCHAR(255),
  franja VARCHAR(255),
  es_hora_pico BOOLEAN,
  PRIMARY KEY (hora_sk)
);

-- dimensión conformada (lentamente cambiante. tipo 2); grano: una versión de una estación (tipo 2); 13 filas
CREATE TABLE dim_estacion (
  estacion_sk INT NOT NULL,
  estacion_id VARCHAR(255),
  codigo VARCHAR(255),
  nombre VARCHAR(255),
  distrito VARCHAR(255),
  latitud DOUBLE,
  longitud DOUBLE,
  elevacion_m DOUBLE,
  activa BOOLEAN,
  version INT,
  valido_desde DATE,
  valido_hasta DATE,
  es_actual BOOLEAN,
  PRIMARY KEY (estacion_sk)
);

-- dimensión conformada; grano: un distrito; 7 filas
CREATE TABLE dim_zona (
  zona_sk INT NOT NULL,
  distrito VARCHAR(255),
  PRIMARY KEY (zona_sk)
);

-- dimensión; grano: un tramo de vía; 5.231 filas
CREATE TABLE dim_via (
  via_sk INT NOT NULL,
  via_id VARCHAR(255),
  nombre VARCHAR(255),
  tipo_via VARCHAR(255),
  tipo_via_nombre VARCHAR(255),
  carriles BIGINT,
  limite_kmh BIGINT,
  longitud_m DOUBLE,
  PRIMARY KEY (via_sk)
);

-- dimensión conformada; grano: un tipo de incidente; 11 filas
CREATE TABLE dim_tipo_evento (
  tipo_evento_sk INT NOT NULL,
  codigo VARCHAR(255),
  nombre VARCHAR(255),
  categoria VARCHAR(255),
  servicio_principal VARCHAR(255),
  es_emergencia BOOLEAN,
  PRIMARY KEY (tipo_evento_sk)
);

-- dimensión conformada; grano: un nivel de severidad; 5 filas
CREATE TABLE dim_severidad (
  severidad_sk INT NOT NULL,
  codigo VARCHAR(255),
  nombre VARCHAR(255),
  orden INT,
  PRIMARY KEY (severidad_sk)
);

-- dimensión conformada; grano: un servicio de emergencia; 4 filas
CREATE TABLE dim_servicio (
  servicio_sk INT NOT NULL,
  codigo VARCHAR(255),
  nombre VARCHAR(255),
  objetivo_min DOUBLE,
  PRIMARY KEY (servicio_sk)
);

-- dimensión; grano: una base de salida de un servicio; 16 filas
CREATE TABLE dim_base (
  base_sk INT NOT NULL,
  servicio VARCHAR(255),
  nombre VARCHAR(255),
  nombre_visible VARCHAR(255),
  tiene_nombre_osm BOOLEAN,
  latitud DOUBLE,
  longitud DOUBLE,
  lugar_cercano VARCHAR(255),
  metros_al_lugar_cercano DOUBLE,
  PRIMARY KEY (base_sk)
);

-- dimensión; grano: una aerolínea; 83 filas
CREATE TABLE dim_aerolinea (
  aerolinea_sk INT NOT NULL,
  codigo_icao VARCHAR(255),
  nombre VARCHAR(255),
  tipo VARCHAR(255),
  PRIMARY KEY (aerolinea_sk)
);

-- dimensión; grano: un aeropuerto; 166 filas
CREATE TABLE dim_aeropuerto (
  aeropuerto_sk INT NOT NULL,
  codigo_icao VARCHAR(255),
  nombre VARCHAR(255),
  pais VARCHAR(255),
  region VARCHAR(255),
  PRIMARY KEY (aeropuerto_sk)
);

-- dimensión; grano: un crucero; 141 filas
CREATE TABLE dim_buque (
  buque_sk INT NOT NULL,
  nombre VARCHAR(255),
  PRIMARY KEY (buque_sk)
);

-- dimensión; grano: un muelle; 8 filas
CREATE TABLE dim_muelle (
  muelle_sk INT NOT NULL,
  codigo VARCHAR(255),
  nombre VARCHAR(255),
  PRIMARY KEY (muelle_sk)
);

-- dimensión; grano: un punto del mar; 4 filas
CREATE TABLE dim_punto_mar (
  punto_mar_sk INT NOT NULL,
  codigo VARCHAR(255),
  nombre VARCHAR(255),
  latitud DOUBLE,
  longitud DOUBLE,
  PRIMARY KEY (punto_mar_sk)
);

-- hecho transaccional; grano: un incidente; 71.965 filas
CREATE TABLE hecho_eventos (
  evento_id VARCHAR(255) NOT NULL,
  fecha_sk INT NOT NULL,
  hora_sk INT NOT NULL,
  tipo_evento_sk INT NOT NULL,
  severidad_sk INT NOT NULL,
  via_sk INT NOT NULL,
  zona_sk INT NOT NULL,
  estacion_sk INT NOT NULL,
  servicio_principal_sk INT NOT NULL,
  inicio_local DATETIME,
  fin_local DATETIME,
  latitud DOUBLE,
  longitud DOUBLE,
  radio_m DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  duracion_min DOUBLE,  -- medida aditiva
  eta_min DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  distancia_km DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  resuelto BOOLEAN,
  estado_actual VARCHAR(255),
  en_tierra BOOLEAN,
  inicio_redondeado BOOLEAN,
  kafka_publicado BOOLEAN,
  n_eventos INT,  -- medida aditiva
  PRIMARY KEY (evento_id),
  FOREIGN KEY (fecha_sk) REFERENCES dim_fecha (fecha_sk),
  FOREIGN KEY (hora_sk) REFERENCES dim_hora (hora_sk),
  FOREIGN KEY (tipo_evento_sk) REFERENCES dim_tipo_evento (tipo_evento_sk),
  FOREIGN KEY (severidad_sk) REFERENCES dim_severidad (severidad_sk),
  FOREIGN KEY (via_sk) REFERENCES dim_via (via_sk),
  FOREIGN KEY (zona_sk) REFERENCES dim_zona (zona_sk),
  FOREIGN KEY (estacion_sk) REFERENCES dim_estacion (estacion_sk),
  FOREIGN KEY (servicio_principal_sk) REFERENCES dim_servicio (servicio_sk)
);

-- hecho transaccional; grano: un servicio que acude a un incidente; 87.282 filas
CREATE TABLE hecho_respuestas (
  evento_id VARCHAR(255) NOT NULL,
  fecha_sk INT NOT NULL,
  hora_sk INT NOT NULL,
  servicio_sk INT NOT NULL,
  base_sk INT NOT NULL,
  tipo_evento_sk INT NOT NULL,
  severidad_sk INT NOT NULL,
  zona_sk INT NOT NULL,
  eta_min DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  distancia_km DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  acceso_m DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  es_principal BOOLEAN,
  fuera_de_objetivo BOOLEAN,  -- medida bandera: se cuenta o se promedia (% fuera del objetivo)
  minutos_de_exceso DOUBLE,  -- medida aditiva
  n_respuestas INT,  -- medida aditiva
  PRIMARY KEY (evento_id, servicio_sk),
  FOREIGN KEY (fecha_sk) REFERENCES dim_fecha (fecha_sk),
  FOREIGN KEY (hora_sk) REFERENCES dim_hora (hora_sk),
  FOREIGN KEY (servicio_sk) REFERENCES dim_servicio (servicio_sk),
  FOREIGN KEY (base_sk) REFERENCES dim_base (base_sk),
  FOREIGN KEY (tipo_evento_sk) REFERENCES dim_tipo_evento (tipo_evento_sk),
  FOREIGN KEY (severidad_sk) REFERENCES dim_severidad (severidad_sk),
  FOREIGN KEY (zona_sk) REFERENCES dim_zona (zona_sk)
);

-- hecho de historia de estados (ciclo de vida); grano: una versión del estado de un incidente (programado. en curso o resuelto); 71.965 filas
CREATE TABLE hecho_eventos_estado (
  evento_id VARCHAR(255) NOT NULL,
  version INT NOT NULL,
  estado VARCHAR(255),
  tipo_evento_sk INT NOT NULL,
  severidad_sk INT NOT NULL,
  fecha_sk INT NOT NULL,
  hora_sk INT NOT NULL,
  valido_desde_utc DATETIME,
  valido_hasta_utc DATETIME,
  fin_publicado_utc DATETIME,
  es_actual BOOLEAN,
  origen VARCHAR(255),
  horas_en_estado DOUBLE,  -- medida aditiva (horas-evento; nula en la versión actual)
  n_versiones INT,  -- medida aditiva
  PRIMARY KEY (evento_id, version),
  FOREIGN KEY (fecha_sk) REFERENCES dim_fecha (fecha_sk),
  FOREIGN KEY (hora_sk) REFERENCES dim_hora (hora_sk),
  FOREIGN KEY (tipo_evento_sk) REFERENCES dim_tipo_evento (tipo_evento_sk),
  FOREIGN KEY (severidad_sk) REFERENCES dim_severidad (severidad_sk)
);

-- hecho de instantánea periódica; grano: una estación en una hora (hora de Aruba); 105.132 filas
CREATE TABLE hecho_lecturas_horarias (
  fecha_sk INT NOT NULL,
  hora_sk INT NOT NULL,
  estacion_sk INT NOT NULL,
  hora_local DATETIME,
  temperatura_media DOUBLE,  -- medida no aditiva: para agregar, ponderar por n_lecturas
  temperatura_max DOUBLE,  -- medida no aditiva (máximo)
  temperatura_min DOUBLE,  -- medida no aditiva (mínimo)
  humedad_media DOUBLE,  -- medida no aditiva: ponderar por n_lecturas
  viento_medio DOUBLE,  -- medida no aditiva: ponderar por n_lecturas
  viento_max DOUBLE,  -- medida no aditiva (máximo)
  presion_media DOUBLE,  -- medida no aditiva: ponderar por n_lecturas
  lluvia_mm DOUBLE,  -- medida semiaditiva: se suma en el tiempo, no entre estaciones o puntos (ahí se promedia)
  uv_max DOUBLE,  -- medida no aditiva (máximo)
  uv_medio DOUBLE,
  visibilidad_media DOUBLE,
  n_lecturas BIGINT,  -- medida aditiva
  PRIMARY KEY (estacion_sk, fecha_sk, hora_sk),
  FOREIGN KEY (fecha_sk) REFERENCES dim_fecha (fecha_sk),
  FOREIGN KEY (hora_sk) REFERENCES dim_hora (hora_sk),
  FOREIGN KEY (estacion_sk) REFERENCES dim_estacion (estacion_sk)
);

-- hecho transaccional; grano: un aterrizaje o despegue en TNCA; 9.895 filas
CREATE TABLE hecho_vuelos (
  fecha_sk INT NOT NULL,
  hora_sk INT NOT NULL,
  aerolinea_sk INT NOT NULL,
  aeropuerto_sk INT NOT NULL,
  movimiento VARCHAR(255) NOT NULL,
  icao24 VARCHAR(255) NOT NULL,
  indicativo VARCHAR(255),
  momento_local DATETIME NOT NULL,
  minutos_seguido DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  n_movimientos INT,  -- medida aditiva
  PRIMARY KEY (icao24, movimiento, momento_local),
  FOREIGN KEY (fecha_sk) REFERENCES dim_fecha (fecha_sk),
  FOREIGN KEY (hora_sk) REFERENCES dim_hora (hora_sk),
  FOREIGN KEY (aerolinea_sk) REFERENCES dim_aerolinea (aerolinea_sk),
  FOREIGN KEY (aeropuerto_sk) REFERENCES dim_aeropuerto (aeropuerto_sk)
);

-- hecho transaccional; grano: una escala de un crucero; 959 filas
CREATE TABLE hecho_escalas_cruceros (
  fecha_sk INT NOT NULL,
  hora_llegada_sk INT NOT NULL,
  buque_sk INT NOT NULL,
  muelle_sk INT NOT NULL,
  llegada_local DATETIME,
  salida_local DATETIME,
  horas_en_puerto DOUBLE,  -- medida aditiva
  dias_en_puerto BIGINT,  -- medida aditiva (días-buque)
  varios_dias BOOLEAN,
  n_escalas INT,  -- medida aditiva
  PRIMARY KEY (buque_sk, fecha_sk),
  FOREIGN KEY (fecha_sk) REFERENCES dim_fecha (fecha_sk),
  FOREIGN KEY (hora_llegada_sk) REFERENCES dim_hora (hora_sk),
  FOREIGN KEY (buque_sk) REFERENCES dim_buque (buque_sk),
  FOREIGN KEY (muelle_sk) REFERENCES dim_muelle (muelle_sk)
);

-- hecho de instantánea periódica; grano: un mes; 7 filas
CREATE TABLE hecho_turismo_mensual (
  mes_sk INT NOT NULL,
  turistas_estancia BIGINT,  -- medida aditiva (llegadas del mes)
  fuente VARCHAR(255),
  PRIMARY KEY (mes_sk),
  FOREIGN KEY (mes_sk) REFERENCES dim_mes (mes_sk)
);

-- hecho de instantánea periódica; grano: una estación en una hora (clima real de su celda); 52.788 filas
CREATE TABLE hecho_clima_real_horario (
  fecha_sk INT NOT NULL,
  hora_sk INT NOT NULL,
  estacion_sk INT NOT NULL,
  ts_local DATETIME,
  temperatura_c DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  humedad_pct DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  lluvia_mm DOUBLE,  -- medida semiaditiva: se suma en el tiempo, no entre estaciones o puntos (ahí se promedia)
  nubosidad_pct DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  viento_kmh DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  viento_dir_grados DOUBLE,
  rafagas_kmh DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  radiacion_wm2 DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  uv DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  es_de_dia BOOLEAN,
  fuente VARCHAR(255),
  PRIMARY KEY (estacion_sk, fecha_sk, hora_sk),
  FOREIGN KEY (fecha_sk) REFERENCES dim_fecha (fecha_sk),
  FOREIGN KEY (hora_sk) REFERENCES dim_hora (hora_sk),
  FOREIGN KEY (estacion_sk) REFERENCES dim_estacion (estacion_sk)
);

-- hecho de instantánea periódica; grano: un punto del mar en una hora; 26.394 filas
CREATE TABLE hecho_mar_horario (
  fecha_sk INT NOT NULL,
  hora_sk INT NOT NULL,
  punto_mar_sk INT NOT NULL,
  ts_local DATETIME,
  altura_ola_m DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  periodo_ola_s DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  direccion_ola_grados BIGINT,
  altura_mar_fondo_m DOUBLE,
  altura_mar_viento_m DOUBLE,
  temperatura_mar_c DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  corriente_kmh DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  nivel_mar_m DOUBLE,  -- medida no aditiva (promediar o recalcular desde los hechos)
  PRIMARY KEY (punto_mar_sk, fecha_sk, hora_sk),
  FOREIGN KEY (fecha_sk) REFERENCES dim_fecha (fecha_sk),
  FOREIGN KEY (hora_sk) REFERENCES dim_hora (hora_sk),
  FOREIGN KEY (punto_mar_sk) REFERENCES dim_punto_mar (punto_mar_sk)
);
