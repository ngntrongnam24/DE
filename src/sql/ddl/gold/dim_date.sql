CREATE TABLE IF NOT EXISTS {table} (
    date_key       INT     NOT NULL COMMENT 'PK dang YYYYMMDD, vd 20201231',
    full_date      DATE    NOT NULL COMMENT 'Ngay duong lich',
    year           INT     NOT NULL COMMENT 'Nam duong lich',
    quarter        INT     NOT NULL COMMENT 'Quy trong nam (1-4)',
    year_quarter   STRING  NOT NULL COMMENT 'Nhan nam-quy, vd 2020-Q4',
    month          INT     NOT NULL COMMENT 'Thang trong nam (1-12)',
    month_name     STRING  NOT NULL COMMENT 'Ten thang (January-December)',
    year_month     STRING  NOT NULL COMMENT 'Nhan nam-thang yyyy-MM, dung cho trend / rolling',
    week_of_year   INT     NOT NULL COMMENT 'Tuan ISO trong nam (1-53)',
    day_of_month   INT     NOT NULL COMMENT 'Ngay trong thang (1-31)',
    day_of_week    INT     NOT NULL COMMENT 'Thu trong tuan (1=Chu nhat .. 7=Thu bay)',
    day_name       STRING  NOT NULL COMMENT 'Ten thu trong tuan',
    is_weekend     BOOLEAN NOT NULL COMMENT 'TRUE neu Thu bay / Chu nhat',
    is_month_start BOOLEAN NOT NULL COMMENT 'TRUE neu ngay dau thang',
    is_month_end   BOOLEAN NOT NULL COMMENT 'TRUE neu ngay cuoi thang',
    _gold_loaded_at TIMESTAMP NOT NULL COMMENT 'Thoi diem build tang Gold'
) USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.merge.mode' = 'copy-on-write',
    'write.update.mode' = 'copy-on-write',
    'write.delete.mode' = 'copy-on-write'
)
