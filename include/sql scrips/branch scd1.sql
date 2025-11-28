--  Google BigQuery 中实现 SCD Type 1（缓慢变化维度类型 1）的增量数据同步逻辑，
--  核心目的是：
--  将 GCS（谷歌云存储）上的 CSV 源数据（branch_raw.csv）
--  通过临时中间表（branch_staging），增量更新到目标表（branch_raw），
--  同时用 last_update 字段记录每条数据的最新更新时间。
-- 整体流程是
--  “创建外部表（接入源数据）→ 定义 SCD1 更新逻辑（存储过程）→ 执行更新 → 验证结果”


-- 核心模块 1：创建存储过程 sp_scd1_branch_update
CREATE OR REPLACE PROCEDURE `usecases-471314.bank_raw.sp_scd1_branch_update`()
BEGIN
-- 1. 目标表不存在则创建
CREATE TABLE IF NOT EXISTS `usecases-471314.bank_raw.branch_raw`(
  branchID int64,FirstName string,
  LastName string,DateOfBirth date,
  Email string,PhoneNumber string,
  Address string,BranchID int64,
  last_update timestamp);

  -- 2. SCD1核心更新逻辑（MERGE语句）
MERGE `usecases-471314.bank_raw.branch_raw` T
USING `usecases-471314.bank_raw.branch_staging` S
ON T.branchID = S.branchID  --匹配条件：用branchID判断是“已有记录更新”还是“新记录插入”

 -- 3. 当匹配到已有记录（branchID存在）：执行更新（SCD1核心：直接覆盖旧值）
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

  -- 4. 当未匹配到记录（branchID不存在）：执行插入（新增数据）
WHEN NOT MATCHED THEN
INSERT (branchID, FirstName, LastName, DateOfBirth, Email, PhoneNumber, Address, BranchID, last_update)
VALUES (S.branchID, S.FirstName, S.LastName, CAST(S.DateOfBirth AS DATE), S.Email, S.PhoneNumber, S.Address, S.BranchID, CURRENT_TIMESTAMP());
END;

-- 核心模块 2：创建外部表 branch_staging（临时中间表）
CREATE OR REPLACE EXTERNAL TABLE `usecases-471314.bank_raw.branch_staging` 
OPTIONS (FORMAT='csv',
 uris=['gs://bank_project_1/branch_raw.csv']);

-- 核心模块 3：执行同步 + 验证结果
-- 1. 调用存储过程，触发SCD1更新（将staging表的数据同步到raw表）
call `usecases-471314.bank_raw.sp_scd1_branch_update`();
-- 2. 查询目标表的记录数，验证同步是否成功
Select count(1) from usecases-471314.bank_raw.branch_raw;

