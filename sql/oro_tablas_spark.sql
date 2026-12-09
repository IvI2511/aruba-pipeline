-- Proyecto Aruba: tablas de la capa oro sobre los Parquet del lago, para Spark SQL (no es sintaxis de Hive).
-- Generado por scripts/22_lago_oro.py con la ubicación real del lago (local o HDFS).

CREATE DATABASE IF NOT EXISTS aruba_oro;
USE aruba_oro;

CREATE TABLE IF NOT EXISTS dim_fecha USING PARQUET LOCATION 'lago/oro/dim_fecha';
CREATE TABLE IF NOT EXISTS dim_mes USING PARQUET LOCATION 'lago/oro/dim_mes';
CREATE TABLE IF NOT EXISTS dim_hora USING PARQUET LOCATION 'lago/oro/dim_hora';
CREATE TABLE IF NOT EXISTS dim_estacion USING PARQUET LOCATION 'lago/oro/dim_estacion';
CREATE TABLE IF NOT EXISTS dim_zona USING PARQUET LOCATION 'lago/oro/dim_zona';
CREATE TABLE IF NOT EXISTS dim_via USING PARQUET LOCATION 'lago/oro/dim_via';
CREATE TABLE IF NOT EXISTS dim_tipo_evento USING PARQUET LOCATION 'lago/oro/dim_tipo_evento';
CREATE TABLE IF NOT EXISTS dim_severidad USING PARQUET LOCATION 'lago/oro/dim_severidad';
CREATE TABLE IF NOT EXISTS dim_servicio USING PARQUET LOCATION 'lago/oro/dim_servicio';
CREATE TABLE IF NOT EXISTS dim_base USING PARQUET LOCATION 'lago/oro/dim_base';
CREATE TABLE IF NOT EXISTS dim_aerolinea USING PARQUET LOCATION 'lago/oro/dim_aerolinea';
CREATE TABLE IF NOT EXISTS dim_aeropuerto USING PARQUET LOCATION 'lago/oro/dim_aeropuerto';
CREATE TABLE IF NOT EXISTS dim_buque USING PARQUET LOCATION 'lago/oro/dim_buque';
CREATE TABLE IF NOT EXISTS dim_muelle USING PARQUET LOCATION 'lago/oro/dim_muelle';
CREATE TABLE IF NOT EXISTS dim_punto_mar USING PARQUET LOCATION 'lago/oro/dim_punto_mar';
CREATE TABLE IF NOT EXISTS hecho_eventos USING PARQUET LOCATION 'lago/oro/hecho_eventos';
MSCK REPAIR TABLE hecho_eventos;
CREATE TABLE IF NOT EXISTS hecho_respuestas USING PARQUET LOCATION 'lago/oro/hecho_respuestas';
CREATE TABLE IF NOT EXISTS hecho_eventos_estado USING PARQUET LOCATION 'lago/oro/hecho_eventos_estado';
CREATE TABLE IF NOT EXISTS hecho_lecturas_horarias USING PARQUET LOCATION 'lago/oro/hecho_lecturas_horarias';
MSCK REPAIR TABLE hecho_lecturas_horarias;
CREATE TABLE IF NOT EXISTS hecho_vuelos USING PARQUET LOCATION 'lago/oro/hecho_vuelos';
CREATE TABLE IF NOT EXISTS hecho_escalas_cruceros USING PARQUET LOCATION 'lago/oro/hecho_escalas_cruceros';
CREATE TABLE IF NOT EXISTS hecho_turismo_mensual USING PARQUET LOCATION 'lago/oro/hecho_turismo_mensual';
CREATE TABLE IF NOT EXISTS hecho_clima_real_horario USING PARQUET LOCATION 'lago/oro/hecho_clima_real_horario';
CREATE TABLE IF NOT EXISTS hecho_mar_horario USING PARQUET LOCATION 'lago/oro/hecho_mar_horario';
