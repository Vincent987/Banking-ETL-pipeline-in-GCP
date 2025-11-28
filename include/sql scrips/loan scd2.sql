-- 这段代码的核心目标是管理贷款（Loans）数据的历史变化。
-- 与 SCD Type 1 直接覆盖旧值不同，SCD Type 2 会保留数据的每一个历史版本，并通过特定字段标记当前有效的版本。
-- 这对于需要追溯历史、审计或分析趋势的场景至关重要，比如银行需要记录一笔贷款从发放、利率调整到最终结清的完整生命周期。
-- 整体流程概览
-- 代码同样遵循 “准备源数据 → 定义更新逻辑 → 执行同步 → 验证结果” 的模式，但内部逻辑更复杂，以实现历史版本的保留。
-- 创建 / 使用外部表 loans_staging：作为源数据的 “指针”，指向 GCS 上的 JSON 文件（loans_day1.json, loans_day2.json）。
-- 调用存储过程 sp_scd2_loans_update：这是核心，内部包含了 SCD Type 2 的完整更新逻辑。
-- 查询验证：通过SELECT语句查看目标表 loans_raw 的记录数和内容，确认同步和历史版本管理是否成功。


CREATE OR REPLACE PROCEDURE `usecases-471314.bank_raw.sp_scd2_loans_update`()
BEGIN
  -- 步骤 1: 创建目标表 (如果不存在)
  CREATE TABLE IF NOT EXISTS `usecases-471314.bank_raw.loans_raw` (
    StartDate DATE,
    LoanType STRING,
    PaymentFrequency STRING,
    InterestRate FLOAT64,
    CustomerID INT64,
    Status STRING,
    LoanID INT64,          -- 贷款唯一标识
    Amount FLOAT64,
    EndDate DATE,
    Collateral STRING,
    -- SCD Type 2 关键字段
    is_current BOOLEAN,    -- 标记当前记录是否有效
    valid_from TIMESTAMP,  -- 记录生效时间
    valid_to TIMESTAMP     -- 记录失效时间
  );

  -- 步骤 2: 执行SCD2历史操作 (核心逻辑)
  
  -- 子步骤 A: 标记旧版本为“已过期”
  MERGE `usecases-471314.bank_raw.loans_raw` T
  USING `usecases-471314.bank_raw.loans_staging` S
  ON T.LoanID = S.LoanID  -- 通过LoanID匹配记录
  WHEN MATCHED AND (
    -- 当匹配到的记录中，以下任意一个业务字段发生了变化
    T.LoanType != S.LoanType OR
    T.PaymentFrequency != S.PaymentFrequency OR
    T.InterestRate != S.InterestRate OR
    T.Amount != S.Amount OR
    T.EndDate != S.EndDate OR
    T.Collateral != S.Collateral OR
    T.Status != S.Status
  )
  AND T.is_current = TRUE  -- 并且该记录在目标表中还是当前有效的版本
  THEN
    -- 执行“过期”操作：将旧版本的is_current设为false，并记录其失效时间
    UPDATE SET 
      T.is_current = FALSE,
      T.valid_to = CURRENT_TIMESTAMP();

  -- 子步骤 B: 插入新版本记录
  -- 注意：这里的目标表路径似乎与前面不一致，可能是笔误，应以开头的usecases-471314为准
  INSERT into `usecases-471314.bank_raw.loans_raw` (
    StartDate, LoanType, PaymentFrequency, InterestRate, CustomerID, Status, LoanID, Amount, EndDate, Collateral, 
    is_current, valid_from, valid_to
  )
  select 
    S.StartDate, S.LoanType, S.PaymentFrequency, S.InterestRate, S.CustomerID, S.Status, S.LoanID, S.Amount,
    S.EndDate, S.Collateral,
    TRUE,               -- 标记为当前有效
    CURRENT_TIMESTAMP(),-- 生效时间为现在
    NULL                -- 当前有效记录，失效时间为NULL
  from `usecases-471314.bank_raw.loans_staging` s;

END;

-- 它是一个指向 GCS 上 JSON 数据源的 “指针” 或 “视图”，方便 BigQuery 读取数据进行后续处理。
-- 这里源文件格式是 JSON。
CREATE OR REPLACE EXTERNAL TABLE `usecases-471314.bank_raw.loans_staging` 
OPTIONS (FORMAT='JSON',
 uris=['gs://bank_project_1/loans_day1.json']);

-- 首次同步 day1 的数据
call `usecases-471314.bank_raw.sp_scd2_loans_update`();
Select count(1) from usecases-471314.bank_raw.loans_raw;

-- 模拟增量同步 day2 的数据
CREATE OR REPLACE EXTERNAL TABLE `usecases-471314.bank_raw.loans_staging` 
OPTIONS (FORMAT='JSON', uris=['gs://bank_project_1/loans_day2.json']);
call `usecases-471314.bank_raw.sp_scd2_loans_update`();
Select count(1) from usecases-471314.bank_raw.loans_raw;
