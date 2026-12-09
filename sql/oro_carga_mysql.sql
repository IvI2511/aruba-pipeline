-- Carga de la capa oro en MySQL (generado por scripts/24_oro_a_mysql.py; no editar a mano)
-- Ejecutar DESDE LA CARPETA DEL PROYECTO: mysql --local-infile=1 <base> < sql/oro_carga_mysql.sql
SET FOREIGN_KEY_CHECKS = 1;

LOAD DATA LOCAL INFILE 'lago/mysql/dim_fecha.csv' INTO TABLE dim_fecha CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (fecha_sk, fecha, anio, trimestre, mes, nombre_mes, anio_mes, mes_sk, dia, dia_semana, nombre_dia, anio_iso, semana_iso, semana_etiqueta, es_fin_de_semana, es_festivo, nombre_festivo, es_laborable, temporada);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_mes.csv' INTO TABLE dim_mes CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (mes_sk, anio, trimestre, mes, nombre_mes, anio_mes, dias, dias_temporada_alta, dias_festivos);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_hora.csv' INTO TABLE dim_hora CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (hora_sk, hora, etiqueta, franja, es_hora_pico);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_estacion.csv' INTO TABLE dim_estacion CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (estacion_sk, estacion_id, codigo, nombre, distrito, latitud, longitud, elevacion_m, activa, version, valido_desde, valido_hasta, es_actual);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_zona.csv' INTO TABLE dim_zona CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (zona_sk, distrito);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_via.csv' INTO TABLE dim_via CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (via_sk, via_id, nombre, tipo_via, tipo_via_nombre, carriles, limite_kmh, longitud_m);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_tipo_evento.csv' INTO TABLE dim_tipo_evento CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (tipo_evento_sk, codigo, nombre, categoria, servicio_principal, es_emergencia);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_severidad.csv' INTO TABLE dim_severidad CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (severidad_sk, codigo, nombre, orden);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_servicio.csv' INTO TABLE dim_servicio CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (servicio_sk, codigo, nombre, objetivo_min);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_base.csv' INTO TABLE dim_base CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (base_sk, servicio, nombre, nombre_visible, tiene_nombre_osm, latitud, longitud, lugar_cercano, metros_al_lugar_cercano);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_aerolinea.csv' INTO TABLE dim_aerolinea CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (aerolinea_sk, codigo_icao, nombre, tipo);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_aeropuerto.csv' INTO TABLE dim_aeropuerto CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (aeropuerto_sk, codigo_icao, nombre, pais, region);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_buque.csv' INTO TABLE dim_buque CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (buque_sk, nombre);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_muelle.csv' INTO TABLE dim_muelle CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (muelle_sk, codigo, nombre);
LOAD DATA LOCAL INFILE 'lago/mysql/dim_punto_mar.csv' INTO TABLE dim_punto_mar CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (punto_mar_sk, codigo, nombre, latitud, longitud);
LOAD DATA LOCAL INFILE 'lago/mysql/hecho_eventos.csv' INTO TABLE hecho_eventos CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (evento_id, fecha_sk, hora_sk, tipo_evento_sk, severidad_sk, via_sk, zona_sk, estacion_sk, servicio_principal_sk, inicio_local, fin_local, latitud, longitud, radio_m, duracion_min, eta_min, distancia_km, resuelto, estado_actual, en_tierra, inicio_redondeado, kafka_publicado, n_eventos);
LOAD DATA LOCAL INFILE 'lago/mysql/hecho_respuestas.csv' INTO TABLE hecho_respuestas CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (evento_id, fecha_sk, hora_sk, servicio_sk, base_sk, tipo_evento_sk, severidad_sk, zona_sk, eta_min, distancia_km, acceso_m, es_principal, fuera_de_objetivo, minutos_de_exceso, n_respuestas);
LOAD DATA LOCAL INFILE 'lago/mysql/hecho_eventos_estado.csv' INTO TABLE hecho_eventos_estado CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (evento_id, version, estado, tipo_evento_sk, severidad_sk, fecha_sk, hora_sk, valido_desde_utc, valido_hasta_utc, fin_publicado_utc, es_actual, origen, horas_en_estado, n_versiones);
LOAD DATA LOCAL INFILE 'lago/mysql/hecho_lecturas_horarias.csv' INTO TABLE hecho_lecturas_horarias CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (fecha_sk, hora_sk, estacion_sk, hora_local, temperatura_media, temperatura_max, temperatura_min, humedad_media, viento_medio, viento_max, presion_media, lluvia_mm, uv_max, uv_medio, visibilidad_media, n_lecturas);
LOAD DATA LOCAL INFILE 'lago/mysql/hecho_vuelos.csv' INTO TABLE hecho_vuelos CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (fecha_sk, hora_sk, aerolinea_sk, aeropuerto_sk, movimiento, icao24, indicativo, momento_local, minutos_seguido, n_movimientos);
LOAD DATA LOCAL INFILE 'lago/mysql/hecho_escalas_cruceros.csv' INTO TABLE hecho_escalas_cruceros CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (fecha_sk, hora_llegada_sk, buque_sk, muelle_sk, llegada_local, salida_local, horas_en_puerto, dias_en_puerto, varios_dias, n_escalas);
LOAD DATA LOCAL INFILE 'lago/mysql/hecho_turismo_mensual.csv' INTO TABLE hecho_turismo_mensual CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (mes_sk, turistas_estancia, fuente);
LOAD DATA LOCAL INFILE 'lago/mysql/hecho_clima_real_horario.csv' INTO TABLE hecho_clima_real_horario CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (fecha_sk, hora_sk, estacion_sk, ts_local, temperatura_c, humedad_pct, lluvia_mm, nubosidad_pct, viento_kmh, viento_dir_grados, rafagas_kmh, radiacion_wm2, uv, es_de_dia, fuente);
LOAD DATA LOCAL INFILE 'lago/mysql/hecho_mar_horario.csv' INTO TABLE hecho_mar_horario CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (fecha_sk, hora_sk, punto_mar_sk, ts_local, altura_ola_m, periodo_ola_s, direccion_ola_grados, altura_mar_fondo_m, altura_mar_viento_m, temperatura_mar_c, corriente_kmh, nivel_mar_m);

-- control: filas por tabla
SELECT table_name, table_rows FROM information_schema.tables WHERE table_schema = DATABASE() ORDER BY table_name;
