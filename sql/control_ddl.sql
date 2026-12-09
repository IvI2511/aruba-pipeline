-- Tablas de control del pipeline (generado por pipeline/mysql.py; no editar a mano). Dialecto MySQL 8.
CREATE TABLE ctl_ejecucion (
  ejecucion_id VARCHAR(40) NOT NULL, modo VARCHAR(20), inicio_utc DATETIME, fin_utc DATETIME, estado VARCHAR(30),
  segundos INT, errores TEXT,
  PRIMARY KEY (ejecucion_id));
CREATE TABLE ctl_paso (
  ejecucion_id VARCHAR(40) NOT NULL, paso VARCHAR(40) NOT NULL, inicio_utc DATETIME, fin_utc DATETIME, segundos DOUBLE,
  estado VARCHAR(10),
  PRIMARY KEY (ejecucion_id, paso), FOREIGN KEY (ejecucion_id) REFERENCES ctl_ejecucion (ejecucion_id));
CREATE TABLE ctl_extraccion (
  ejecucion_id VARCHAR(40) NOT NULL, recurso VARCHAR(40) NOT NULL, peticiones INT, filas_recibidas BIGINT,
  filas_nuevas BIGINT, errores INT,
  PRIMARY KEY (ejecucion_id, recurso), FOREIGN KEY (ejecucion_id) REFERENCES ctl_ejecucion (ejecucion_id));
CREATE TABLE ctl_problema_fase1 (
  problema INT NOT NULL, dataset VARCHAR(20), dimension VARCHAR(20), columnas VARCHAR(80), descripcion VARCHAR(255),
  filas_fase1 BIGINT, tratamiento_fase1 VARCHAR(255),
  PRIMARY KEY (problema));
CREATE TABLE ctl_regla_calidad (
  regla_id VARCHAR(5) NOT NULL, problemas_fase1 VARCHAR(20), tabla VARCHAR(20), accion VARCHAR(20), descripcion TEXT,
  donde VARCHAR(255),
  PRIMARY KEY (regla_id));
CREATE TABLE ctl_regla_problema (
  regla_id VARCHAR(5) NOT NULL, problema INT NOT NULL,
  PRIMARY KEY (regla_id, problema), FOREIGN KEY (regla_id) REFERENCES ctl_regla_calidad (regla_id),
  FOREIGN KEY (problema) REFERENCES ctl_problema_fase1 (problema));
CREATE TABLE ctl_resultado_regla (
  ejecucion_id VARCHAR(40) NOT NULL, n INT NOT NULL, regla_id VARCHAR(5) NOT NULL, tabla VARCHAR(20),
  regla VARCHAR(255), filas_afectadas BIGINT, accion VARCHAR(120),
  PRIMARY KEY (ejecucion_id, n), FOREIGN KEY (ejecucion_id) REFERENCES ctl_ejecucion (ejecucion_id),
  FOREIGN KEY (regla_id) REFERENCES ctl_regla_calidad (regla_id));
CREATE TABLE ctl_control_calidad (
  ejecucion_id VARCHAR(40) NOT NULL, n INT NOT NULL, tipo VARCHAR(30), tabla VARCHAR(60), control VARCHAR(120),
  resultado VARCHAR(10), valor DOUBLE, esperado VARCHAR(40),
  PRIMARY KEY (ejecucion_id, n), FOREIGN KEY (ejecucion_id) REFERENCES ctl_ejecucion (ejecucion_id));
CREATE TABLE ctl_cuarentena (
  cuarentena_id BIGINT NOT NULL, tabla VARCHAR(20), clave VARCHAR(120), regla_id VARCHAR(5) NOT NULL, motivo TEXT,
  registro TEXT, ejecucion_id VARCHAR(40), fecha_carga DATE,
  PRIMARY KEY (cuarentena_id), FOREIGN KEY (regla_id) REFERENCES ctl_regla_calidad (regla_id));
