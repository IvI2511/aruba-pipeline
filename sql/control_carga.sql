-- Carga de las tablas de control (generado por pipeline/mysql.py; no editar a mano)
SET FOREIGN_KEY_CHECKS = 1;
LOAD DATA LOCAL INFILE 'lago/mysql/ctl_ejecucion.csv' INTO TABLE ctl_ejecucion CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (ejecucion_id, modo, inicio_utc, fin_utc, estado, segundos, errores);
LOAD DATA LOCAL INFILE 'lago/mysql/ctl_paso.csv' INTO TABLE ctl_paso CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (ejecucion_id, paso, inicio_utc, fin_utc, segundos, estado);
LOAD DATA LOCAL INFILE 'lago/mysql/ctl_extraccion.csv' INTO TABLE ctl_extraccion CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (ejecucion_id, recurso, peticiones, filas_recibidas, filas_nuevas, errores);
LOAD DATA LOCAL INFILE 'lago/mysql/ctl_problema_fase1.csv' INTO TABLE ctl_problema_fase1 CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (problema, dataset, dimension, columnas, descripcion, filas_fase1, tratamiento_fase1);
LOAD DATA LOCAL INFILE 'lago/mysql/ctl_regla_calidad.csv' INTO TABLE ctl_regla_calidad CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (regla_id, problemas_fase1, tabla, accion, descripcion, donde);
LOAD DATA LOCAL INFILE 'lago/mysql/ctl_regla_problema.csv' INTO TABLE ctl_regla_problema CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (regla_id, problema);
LOAD DATA LOCAL INFILE 'lago/mysql/ctl_resultado_regla.csv' INTO TABLE ctl_resultado_regla CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (ejecucion_id, n, regla_id, tabla, regla, filas_afectadas, accion);
LOAD DATA LOCAL INFILE 'lago/mysql/ctl_control_calidad.csv' INTO TABLE ctl_control_calidad CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (ejecucion_id, n, tipo, tabla, control, resultado, valor, esperado);
LOAD DATA LOCAL INFILE 'lago/mysql/ctl_cuarentena.csv' INTO TABLE ctl_cuarentena CHARACTER SET utf8mb4
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '' LINES TERMINATED BY '\n'
  IGNORE 1 LINES (cuarentena_id, tabla, clave, regla_id, motivo, registro, ejecucion_id, fecha_carga);
