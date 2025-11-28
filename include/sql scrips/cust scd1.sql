--  Google BigQuery 中实现客户表（customer_raw）SCD Type 1（缓慢变化维度类型 1）
--  的 “首次全量 + 后续增量” 数据同步逻辑，
--  核心目的是：通过外部表接入 GCS 上的客户 CSV 数据，将 “首次全量数据” 和 “后续增量数据” 逐步同步到目标表，
--  同时用 last_update 字段记录每条数据的最新更新时间（不保留历史版本）。
-- 整体流程概览
-- 代码分为 “首次全量同步” 和 “后续增量同步” 两个阶段，
-- 每个阶段都遵循 “外部表（接入 GCS 数据）→ 存储过程（SCD1 更新）→ 查询验证（同步结果）” 的逻辑。


-- SCD Type 1 策略：不保留客户数据的历史版本，只要 CSV 中有更新（比如客户地址变更），
-- 就直接覆盖目标表的旧数据，仅用 last_update 记录最新状态；

-- 核心封装：存储过程 sp_scd1_customer_update（SCD1 更新逻辑）
-- 1. 确保目标表（最终存储客户数据）存在，不存在则创建
CREATE OR REPLACE PROCEDURE `usecases-471314.bank_raw.sp_scd1_customer_update`()
BEGIN
CREATE TABLE IF NOT EXISTS `usecases-471314.bank_raw.customer_raw`(
  CustomerID int64,FirstName string,
  LastName string,DateOfBirth date,
  Email string,PhoneNumber string,
  Address string,BranchID int64,
  last_update timestamp);

 -- 2. SCD1核心逻辑：MERGE（批量更新+插入）
MERGE `usecases-471314.bank_raw.customer_raw` T
USING `usecases-471314.bank_raw.customer_staging` S
ON T.CustomerID = S.CustomerID

 -- 3. 当匹配到已有客户（CustomerID存在）：执行更新（SCD1核心：直接覆盖旧值）
WHEN MATCHED THEN
UPDATE SET
  T.FirstName = S.FirstName,
  T.LastName = S.LastName,
  T.DateOfBirth = CAST(S.DateOfBirth AS DATE),
  T.Email = S.Email,
  T.PhoneNumber = S.PhoneNumber,
  T.Address = S.Address,
  T.BranchID = S.BranchID,
  T.last_update = CURRENT_TIMESTAMP()

-- 4. 当未匹配到客户（CustomerID不存在）：执行插入（新增客户数据）
WHEN NOT MATCHED THEN
INSERT (CustomerID, FirstName, LastName, DateOfBirth, Email, PhoneNumber, Address, BranchID, last_update)
VALUES (S.CustomerID, S.FirstName, S.LastName, CAST(S.DateOfBirth AS DATE), S.Email, S.PhoneNumber, S.Address, S.BranchID, CURRENT_TIMESTAMP());
END;

-- 阶段 1：首次全量同步（从 cust.csv 同步全量客户数据）
CREATE OR REPLACE EXTERNAL TABLE `usecases-471314.bank_raw.customer_staging` 
OPTIONS (FORMAT='csv',
 uris=['gs://bank_project_1/cust.csv']); -- 源数据地址：GCS桶中的全量客户文件

 -- 2. 调用存储过程，触发首次全量同步
call `usecases-471314.bank_raw.sp_scd1_customer_update`();
-- 3. 验证同步结果
Select count(1) from usecases-471314.bank_raw.customer_raw;
Select * from usecases-471314.bank_raw.customer_raw where customerid in (404570, 404571, 404572, 404573, 404574);

-- 阶段 2：后续增量同步（从 cust1.csv 同步新增 / 变更客户数据）
--Source writes the subsequent customer info into GCS customer_day2.json from day2 onwards, load incremental data

-- 1. 重建外部表：指向GCS上的增量CSV文件（cust1.csv）
CREATE OR REPLACE EXTERNAL TABLE `usecases-471314.bank_raw.customer_staging` 
OPTIONS (FORMAT='csv',
 uris=['gs://bank_project_1/cust1.csv']);
 -- 2. 调用存储过程，触发增量同步
call `usecases-471314.bank_raw.sp_scd1_customer_update`();
-- 3. 验证增量同步结果
Select count(1) from usecases-471314.bank_raw.customer_raw;
Select * from usecases-471314.bank_raw.customer_raw where customerid in (404570, 404571, 404572, 404573, 404574);
