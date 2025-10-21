#  面试题提示快速索引_V2.5_20250625

# 一、Linux相关

 ## 1.Linux命令举例 

1.切换目录 cd

2.查看文件内容

cat

head -n 查看前几行

tail -n 查看后几行内容

tail -f  常用于实时查看日志文件

less 分页查看

3.查看进程

ps -ef

isof 查看端口号 常用 isof：8080

4.linux三剑客：grep，sed，awk

常用grep查找文件中是否包含某内容：

 例如#递归查找/root/test目录下所有包含zs内容的文件及对应内容的行数

 grep -rn "zs" /root/test/*

（-r表示递归查找文件夹下所有文件，-n显示文件中包含内容的行号）

sed -i  '/s/要替换的内容/替换后的内容/g'  文件名 --对文件中的内容进行替换

   常用的还有 p、d、i、a等用于打印，删除，行前插入，行后插入等操作

awk 按照列对文件进行处理

​     里面的FS用于指定分隔符，OFS用于指定输出的分割符，{}里面写一些命令 

5.其他

ping 网络相关

free -m 查看内存

df -h 查看磁盘

find 例如查找以a开头的文件 ，可以使用命令： find 路径/ -type f-name "a*"  

（-type，可以指定为f或者d，f表示查找普通文件，d表示查找目录 文件名-name）

6.权限

chmod 修改权限

chown 修改拥有者

7.管道符 |

前一条指令的输出作为后一条指令的输入，可以连接多个linux命令

比如：ps -ef | grep hive   --查看hive相关的进程

## 2.shell脚本举例

### 2.1 文字表述

```shell

我们做的这个 shell 脚本，主要是给银行的信贷数仓搭了个自动化的 ETL 流水线。以前银行的数据散在各个业务系统里，得人工处理，现在通过这个脚本每天自动抽数据、洗数据、算指标，最后生成风险报表，把 M3 + 逾期率这些关键指标实时算出来，还能自动报警，解放了人力还减少了出错率。
脚本的核心流程咋运作？分 7 步走

1.开工前先检查环境
一上来先看看 Hive 服务能不能用（就像开机前检查机器运转），然后加载数据库配置、建日志文件，把准备工作做好。如果 Hive 挂了，马上发邮件报警，避免后面白干活。

2.从业务系统搬数据到数仓
用 Sqoop 工具从核心业务系统抽贷款账户、还款记录这些原始数据，只抽昨天更新的（增量抽取），搬到数仓的 ODS 层存着。比如贷款账户表，会按 update_time 过滤，只搬有变化的数据，省时间又省资源。

3.清洗和加工数据
把 ODS 层的原始数据扔进 Hive 里洗干净：处理空值、标准化手机号、关联贷款和还款记录。比如把不同表的贷款 ID 和客户 ID 配对，变成 DWD 层的明细数据，就像把原材料加工成半成品。

4.算核心风险指标（M3 + 逾期率）
用 Hive SQL 算 M3 + 逾期率，公式是 “逾期 90 天以上的贷款余额 / 总贷款余额”。算完后存到 ADS 层，同时检查这个指标有没有超过 5% 的阈值。比如某天算出来是 8%，马上给风险经理发邮件：“大哥，逾期率超标了，快来看！”
数据质量 “质检”

5.像质检员一样检查两件事：
今天的 M3 + 逾期率和昨天比波动有没有超过 10%（比如昨天 3%，今天突然 5%，可能数据出错了）；
对比 DWD 层和 DWS 层的数据行数，看看有没有抽漏（比如 DWD 有 10 万条，DWS 只有 1 万条，肯定哪里漏了）。

6.生成风险报表
调用 Python 脚本从 ADS 层取数据，生成 CSV 格式的风险报表，存到 HDFS 上。报表里会有逾期率趋势图、高风险客户列表这些，方便业务部门直接用。

7.同步数据到业务系统
最后用 Sqoop 把 ADS 层的数据导回业务系统的数据库，这样信贷审批系统、风险管理系统就能实时拿到最新的风险数据，比如审批贷款时能看到客户的逾期历史。

这个脚本的技术亮点在哪？
自动重试机制：比如抽数据失败了，会自动重试 3 次，每次等的时间越来越长（第一次 2 秒，第二次 4 秒，第三次 8 秒），就像打游戏失败了重来，越挫越勇。
全流程日志 + 报警：每一步都记日志，出问题马上邮件报警，比如 M3 + 逾期率波动超过 10%，或者数据行数对不上，管理员能立刻收到通知。

参数化设计：数据库连接、日期参数都放在配置文件里，要处理上个月的数据，改个参数就行，不用改代码，方便维护。
多技术栈集成：Sqoop 抽数据、Hive 算指标、Python 生成报表，把各个工具的优势都用上了，就像组队打怪，各干各的强项。

这个脚本给银行带来了啥价值？
效率提升：以前人工处理要 1 天，现在脚本跑批只要 2 小时，还不用人盯着。
风险可控：实时监控 M3 + 逾期率，超过阈值自动报警，比如某分行逾期率突然飙升，风险部门能马上介入。
数据准确：通过行数校验、波动检查，把数据错误率从 5% 降到了 0.1%，监管报表再也没出过错。

```

  ###  2.2 脚本举例

```shell
#!/bin/bash

# 信贷离线数仓数据处理脚本
# 功能：每日定时调度信贷数据处理任务，包含数据抽取、清洗、转换、质量校验和异常通知

# ============== 配置参数 ==============
LOG_PATH="/data/logs/credit_etl"
DATE=$(date -d "yesterday" +%Y%m%d)  # 默认处理昨天数据
BATCH_ID="${DATE}_$(date +%s)"  --批次号
MAX_RETRY=3  # 最大重试次数
HIVE_DB="credit_data_warehouse" 
EMAIL_ALERT_LIST="risk_manager@example.com,data_admin@example.com"
SCRIPT_DIR=$(cd "$(dirname "$0")" || exit; pwd)  --脚本描述

# 加载配置文件
if [[ -f "${SCRIPT_DIR}/config.properties" ]]; then
    source "${SCRIPT_DIR}/config.properties"
else
    echo "配置文件 config.properties 不存在！" >&2
    exit 1
fi

# 创建日志目录
mkdir -p "${LOG_PATH}/${DATE}"
LOG_FILE="${LOG_PATH}/${DATE}/${BATCH_ID}.log"

# ============== 日志函数 ==============
log_info() {
    local msg="[INFO] $(date '+%Y-%m-%d %H:%M:%S') $1"
    echo "$msg"
    echo "$msg" >> "$LOG_FILE"
}

log_error() {
    local msg="[ERROR] $(date '+%Y-%m-%d %H:%M:%S') $1"
    echo "$msg" >&2
    echo "$msg" >> "$LOG_FILE"
}

send_alert() {
    local subject="信贷数仓ETL异常: $1"
    local content="批次ID: ${BATCH_ID}\n日期: ${DATE}\n错误信息: $2\n\n请立即处理！"
    
    # 发送邮件告警
    echo -e "$content" | mail -s "$subject" "$EMAIL_ALERT_LIST"
    
    # 同时记录到日志
    log_error "已发送告警邮件: $subject"
}

# ============== 主函数 ==============
main() {
    log_info "===== 信贷离线数仓ETL任务开始 (批次ID: ${BATCH_ID}) ====="
    
    # 1. 检查Hive服务是否可用
    check_hive_service
    
    # 2. 执行数据抽取
    log_info "开始执行数据抽取..."
    execute_with_retry "extract_data"
    
    # 3. 执行数据清洗与转换
    log_info "开始执行数据清洗与转换..."
    execute_with_retry "transform_data"
    
    # 4. 计算核心指标 (M3+逾期率)
    log_info "开始计算M3+逾期率..."
    execute_with_retry "calculate_m3_overdue_rate"
    
    # 5. 执行数据质量校验
    log_info "开始执行数据质量校验..."
    execute_with_retry "validate_data_quality"
    
    # 6. 生成报表
    log_info "开始生成报表..."
    execute_with_retry "generate_reports"
    
    # 7. 同步数据到业务系统
    log_info "开始同步数据到业务系统..."
    execute_with_retry "sync_to_business_system"
    
    log_info "===== 信贷离线数仓ETL任务完成 (批次ID: ${BATCH_ID}) ====="
}

# ============== 子函数 ==============
check_hive_service() {
    log_info "检查Hive服务状态..."
    hive -e "SELECT 1" > /dev/null 2>&1
    
    if [[ $? -ne 0 ]]; then
        log_error "Hive服务不可用！"
        send_alert "Hive服务异常" "无法连接到Hive服务，请检查集群状态。"
        exit 1
    fi
    
    log_info "Hive服务正常。"
}

extract_data() {
    # 从业务系统抽取数据到ODS层
    log_info "从业务系统抽取数据..."
    
    # 抽取贷款账户数据
    sqoop import \
        --connect "${DB_URL}" \
        --username "${DB_USER}" \
        --password "${DB_PASSWORD}" \
        --table "loan_account" \
        --target-dir "/user/hive/warehouse/${HIVE_DB}/ods/loan_account/dt=${DATE}" \
        --incremental append \
        --check-column "update_time" \
        --last-value "$(date -d "yesterday" +%Y-%m-%d)" \
        --delete-target-dir \
        --num-mappers 4 \
        >> "$LOG_FILE" 2>&1
    
    if [[ $? -ne 0 ]]; then
        log_error "贷款账户数据抽取失败！"
        return 1
    fi
    
    # 类似地抽取还款计划、还款记录等其他表...
    
    log_info "数据抽取完成。"
}

transform_data() {
    # 执行Hive SQL进行数据清洗和转换
    log_info "执行数据清洗和转换..."
    
    hive -hiveconf dt="${DATE}" -f "${SCRIPT_DIR}/scripts/transform_data.hql" >> "$LOG_FILE" 2>&1
    
    if [[ $? -ne 0 ]]; then
        log_error "数据清洗和转换失败！"
        return 1
    fi
    
    log_info "数据清洗和转换完成。"
}

calculate_m3_overdue_rate() {
    # 计算M3+逾期率
    log_info "计算M3+逾期率..."
    
    hive -hiveconf dt="${DATE}" -hiveconf batch_id="${BATCH_ID}" \
        -f "${SCRIPT_DIR}/scripts/calculate_m3_overdue_rate.hql" >> "$LOG_FILE" 2>&1
    
    if [[ $? -ne 0 ]]; then
        log_error "M3+逾期率计算失败！"
        return 1
    fi
    
    # 获取计算结果并记录
    local m3_rate=$(hive -S -e "SELECT m3_plus_overdue_rate FROM ${HIVE_DB}.ads_credit_risk_daily WHERE dt='${DATE}' LIMIT 1")
    log_info "M3+逾期率计算结果: ${m3_rate}%"
    
    # 检查阈值
    if (( $(echo "$m3_rate > 5.0" | bc -l) )); then
        log_error "M3+逾期率超过阈值(5%)！当前值: ${m3_rate}%"
        send_alert "M3+逾期率异常" "M3+逾期率达到 ${m3_rate}%，超过阈值5%，请关注！"
    fi
}

validate_data_quality() {
    # 执行数据质量校验
    log_info "执行数据质量校验..."
    
    # 校验M3+逾期率波动是否超过10%
    local today_rate=$(hive -S -e "SELECT m3_plus_overdue_rate FROM ${HIVE_DB}.ads_credit_risk_daily WHERE dt='${DATE}' LIMIT 1")
    local yesterday=$(date -d "${DATE} -1 day" +%Y%m%d)
    local yesterday_rate=$(hive -S -e "SELECT m3_plus_overdue_rate FROM ${HIVE_DB}.ads_credit_risk_daily WHERE dt='${yesterday}' LIMIT 1")
    
    # 计算波动百分比
    if [[ -n "$today_rate" && -n "$yesterday_rate" && "$yesterday_rate" != "0.0" ]]; then
        local diff=$(echo "scale=2; abs(($today_rate - $yesterday_rate) / $yesterday_rate * 100)" | bc)
        
        if (( $(echo "$diff > 10.0" | bc -l) )); then
            log_error "M3+逾期率波动异常！昨日: ${yesterday_rate}%，今日: ${today_rate}%，波动: ${diff}%"
            send_alert "数据波动异常" "M3+逾期率波动超过10%，昨日: ${yesterday_rate}%，今日: ${today_rate}%，波动: ${diff}%"
            return 1
        fi
    fi
    
    # 校验各层数据行数一致性
    local dwd_count=$(hive -S -e "SELECT COUNT(*) FROM ${HIVE_DB}.dwd_loan_repayment_detail WHERE data_date='${DATE}'")
    local dws_count=$(hive -S -e "SELECT COUNT(*) FROM ${HIVE_DB}.dws_loan_overdue_metrics WHERE data_date='${DATE}'")
    
    if [[ "$dwd_count" -lt 100 || "$dws_count" -lt 100 ]]; then
        log_error "数据行数异常！DWD层: ${dwd_count}，DWS层: ${dws_count}"
        send_alert "数据行数异常" "DWD层或DWS层数据行数过少，DWD: ${dwd_count}，DWS: ${dws_count}"
        return 1
    fi
    
    log_info "数据质量校验通过。"
}

generate_reports() {
    # 生成风险报表
    log_info "生成风险报表..."
    
    # 使用Python脚本生成报表
    python3 "${SCRIPT_DIR}/scripts/generate_risk_report.py" --date "${DATE}" --batch-id "${BATCH_ID}" >> "$LOG_FILE" 2>&1
    
    if [[ $? -ne 0 ]]; then
        log_error "报表生成失败！"
        return 1
    fi
    
    log_info "报表生成完成，已保存至 HDFS: /user/hive/warehouse/${HIVE_DB}/reports/risk_report_${DATE}.csv"
}

sync_to_business_system() {
    # 同步数据到业务系统
    log_info "同步数据到业务系统..."
    
    # 使用Sqoop导出数据
    sqoop export \
        --connect "${TARGET_DB_URL}" \
        --username "${TARGET_DB_USER}" \
        --password "${TARGET_DB_PASSWORD}" \
        --table "risk_metrics" \
        --export-dir "/user/hive/warehouse/${HIVE_DB}/ads/credit_risk_daily/dt=${DATE}" \
        --input-fields-terminated-by '\001' \
        --num-mappers 2 \
        >> "$LOG_FILE" 2>&1
    
    if [[ $? -ne 0 ]]; then
        log_error "数据同步失败！"
        return 1
    fi
    
    log_info "数据同步完成。"
}

# 带重试机制的执行函数
execute_with_retry() {
    local func_name=$1
    local retry=0
    
    while [[ $retry -lt $MAX_RETRY ]]; do
        log_info "执行 $func_name (尝试 $((retry+1))/$MAX_RETRY)..."
        
        $func_name
        local exit_code=$?
        
        if [[ $exit_code -eq 0 ]]; then
            log_info "$func_name 执行成功！"
            return 0
        fi
        
        log_error "$func_name 执行失败，错误码: $exit_code"
        retry=$((retry+1))
        
        if [[ $retry -lt $MAX_RETRY ]]; then
            local wait_time=$((2 ** retry))  # 指数退避
            log_info "等待 $wait_time 秒后重试..."
            sleep $wait_time
        fi
    done
    
    log_error "$func_name 达到最大重试次数，任务失败！"
    send_alert "$func_name 失败" "任务 ${func_name} 重试 ${MAX_RETRY} 次后仍失败，请检查！"
    return 1
}

# 执行主函数
main
exit $?    
```



# 二、hive相关

### 1.hive里有哪些窗口函数（oracle同理）

01 排名函数

row_number （1234）我们之前常用来计算用户连续登录天数，判断活跃度
其他排名函数：dense_rank()   （1223） rank（1224）

02 偏移函数 常用在 判断连续触发的，登录之类的需求中，之前的风控模型和客户活跃度模型 用的蛮多的

03 聚合窗口函数（sum max min avg count） 和聚合函数类似，但是可以保留数据，比如按序累加的时候

### 2.hive和传统数据库（oracle）的区别/HiveSQL 与标准 SQL 的区别

|            | HiveSQL                                                      | 标准 SQL                                            |
| ---------- | ------------------------------------------------------------ | --------------------------------------------------- |
| 执行引擎   | 基于 Hadoop（MapReduce/Tez/Spark）<br />是批处理风格，执行慢但能处理 PB 级数据 | 基于数据库引擎（如 InnoDB）<br />适合毫秒级事务处理 |
| 实时性     | 延迟高，适用于离线分析                                       | 实时响应，适用于事务处理                            |
| 更新支持   | 默认不支持 UPDATE/DELETE                                     | 原生支持事务及数据更新                              |
| 数据格式   | 默认TEXTFILE、常用ORC、还有Parquet 等                        | 通常为数据库内部格式                                |
| 存储结构   | HDFS 上的文件，列式存储多                                    | 页结构行存储为主                                    |
| 分区与分桶 | 支持partition by（分区）与clustered by（分桶）               | 分区表                                              |
| 函数支持   | 丰富的大数据函数、结构化数据函数（如 LATERAL VIEW）          | 传统 SQL 函数与窗口函数为主                         |
| 适用场景   | 离线批量分析（OLAP）                                         | 实时事务处理（OLTP）                                |

### 3.hive 排序的区别

ORDER BY     全局排序（只有1个reduce）   效率很低，很少使用

SORT BY    每个 reduce 内排序,可以指定排序规则(升序/降序) 

DISTRIBUTE BY   本身没有排序的功能，通常和SORT BY组合使用       先分组再排序

CLUSTER BY   分桶表常用    保证桶内顺序 只能升序，不能降序

### 4.Hive 优化

Hive SQL 的性能瓶颈往往来自数据量大、分布不均、IO繁重等问题

通常会从**表结构设计、SQL语句、执行计划、资源配置**四个方面逐步排查问题

  #### 4.1 做一些表结构排查

创建分区分桶表

使用orc存储 + Snappy 压缩

#### 4.2 sql语句优化

```
- 先过滤，再join
- 避免SELECT *`
- Join 顺序不合理，大表 join 大表我会 小表用 mapjoin() 提前加载进内存
- 未加 LIMIT，导致临时输出数据爆炸 我会用 LIMIT 控制调试时数据量
- 使用left semi join 替换一些有子查询的语句(仅返回左表的数据)
- 使用group by 替换distinct
- 使用union all 替换union

```



##### 4.2.1 具体例子-关联查询优化

```sql
例子一：关联查询优化
场景：在银行信贷数据中，要将客户基本信息表（customer_info）和贷款申请表（loan_application）通过客户 ID 进行关联查询，以获取申请贷款客户的详细信息。但随着数据量增长，查询速度变慢。
优化前 SQL：


SELECT * 
FROM customer_info ci
JOIN loan_application la ON ci.customer_id = la.customer_id;

分析：未对关联字段建立索引，在大表关联时会进行全表扫描，导致查询性能低下。
优化措施：
在customer_info表的customer_id字段和loan_application表的customer_id字段上分别创建索引。
明确选择需要的字段，而不是使用*通配符。
优化后 SQL：


-- 先创建索引
CREATE INDEX idx_customer_id ON customer_info (customer_id);
CREATE INDEX idx_loan_customer_id ON loan_application (customer_id);

-- 再执行查询
SELECT ci.customer_name, ci.customer_address, la.loan_amount, la.loan_status
FROM customer_info ci
JOIN loan_application la ON ci.customer_id = la.customer_id;

效果：创建索引后，关联查询时可以直接通过索引快速定位匹配的数据，避免了全表扫描，查询速度大幅提升。

```

##### 4.2.2 具体例子-数据倾斜优化

```sql
数据倾斜优化
场景：对贷款申请表按贷款类型进行分组统计贷款金额总和，但发现某些热门贷款类型的数据量特别大，导致数据倾斜，计算速度缓慢。
优化前 SQL：

sql
SELECT loan_type, SUM(loan_amount) AS total_amount
FROM loan_application
GROUP BY loan_type;

分析：某些loan_type的记录数远远多于其他类型，使得在分组聚合时，处理这些热门loan_type的 Reducer 任务数据量过大，成为整个作业的瓶颈。
优化措施：
开启 Hive 的倾斜优化参数set hive.groupby.skewindata=true;。
对数据进行加盐处理，在GROUP BY之前为loan_type添加随机前缀，将大 Key 拆分为多个子 Key，在最后聚合时恢复原始结果。
优化后 SQL：

sql
-- 开启倾斜优化参数
set hive.groupby.skewindata=true;

-- 加盐处理
SELECT loan_type, SUM(loan_amount) AS total_amount
FROM (
    SELECT CONCAT(CAST(FLOOR(RAND()*10) AS STRING), '_', loan_type) AS salted_loan_type, loan_amount
    FROM loan_application
) t
GROUP BY loan_type;

效果：通过参数优化和加盐处理，将原本集中在少数 Reducer 上的热门loan_type数据分散到多个 Reducer 上进行处理，避免了单点瓶颈，作业执行时间显著缩短。
```

##### 4.2.3 具体例子-子查询优化

```sql

例子三：子查询优化
场景：需要查询每个客户的贷款申请次数以及平均贷款金额，并且要求平均贷款金额大于一定阈值。通过子查询来实现，但查询性能不佳。
优化前 SQL：

sql
SELECT customer_id, loan_count, average_amount
FROM (
    SELECT customer_id, COUNT(*) AS loan_count, AVG(loan_amount) AS average_amount
    FROM loan_application
    GROUP BY customer_id
) t
WHERE average_amount > 50000;


分析：子查询先对所有客户进行分组统计，然后再在结果中过滤平均贷款金额大于阈值的记录。这种方式在数据量较大时，子查询的结果集可能会很大，导致后续过滤操作效率低下。
优化措施：将过滤条件下推到子查询中，先在子查询中过滤掉不符合条件的记录，再进行分组统计。
优化后 SQL：

sql
SELECT customer_id, loan_count, average_amount
FROM (
    SELECT customer_id, COUNT(*) AS loan_count, AVG(loan_amount) AS average_amount
    FROM loan_application
    WHERE loan_amount > 50000
    GROUP BY customer_id
) t;
```



#### 4.3 任务调度层排查

- Reduce 数量默认或过少，造成任务集中 我会 调参 `reduce.tasks`合理设置 Reduce 数量，
- 未开启并行执行，任务串行 我会用 `set hive.exec.parallel=true` 开启并行参数

#### 4.4 数据倾斜

##### 4.4.1数据倾斜产生的原因

（按照MR执行流程回答）

1.Map 阶段理论上不会产生数据倾斜

2.Shuffle 阶段（数据倾斜核心阶段）

- 将 map 输出根据 key 进行**hash 分区**
- 按 reduce task 数量划分分区
- 相同 key 的 kv 会被送到同一个 reduce task
- reduce 获取全部属于自己分区的数据后开始执行

数据倾斜根本原因：

> **某些 key 的数据量远超其他 key，导致对应的 reduce 处理压力过大。**

**例如：**

- join key 中`NULL`占比特别高
- 某个用户（user_id）行为数据占了 60%
- 某个城市/渠道点击量远大于其他

所以：

- Map 输出的 kv 分布不均
- Shuffle 后的数据倾斜分布到 reduce 时就变成瓶颈
- **这个阶段最容易导致 reduce 端某个 task“拖慢全局”**

3.Reduce 阶段

职责：

- 收集来自所有 map 的属于自己分区的 kv 对
- 执行 group by、join、聚合、排序等操作

倾斜表现：

- 某些 reduce task 数据量远远大于其他
- 执行时间长，导致全局执行被 block
- Hive 作业运行时间不可预测

##### 4.4.2如何发现数据倾斜

1. **观察 Job 执行时间**

- 某些 Reducer 明显慢于其他 Reducer。
- 作业卡在“99%”阶段长时间不结束。

2. **查看 Hadoop/Tez Web UI**

- Reduce Task 的数据量分布非常不均（部分任务处理几 MB，部分处理几 GB）。
- 某个 task retry 次数高，甚至失败。

4. **SQL 分析**

- 使用 `group by`、`join` 时，key 值集中（如 NULL、大量重复 id）容易倾斜。



##### 4.4.3处理数据倾斜的方法

```
- 某些 Key 频次过高，造成 reduce 任务严重倾斜，提前拆分热点数据
- 大表拆分成小表
- 加随机前后缀进行打散
- 调参设置合理的map和reduce数量
```

##### 4.4.4数据倾斜的具体案例

案例背景

```sql
某股份制银行信贷离线数仓基于 Hive/Spark 架构，核心任务是每日生成贷款申请分析报表，涉及对贷款申请表（loan_application）、客户信息表（customer_info）、** 贷款机构表（branch_info）的关联分析，最终按贷款机构代码（branch_id）** 进行分组统计。

数据倾斜现象
业务场景：总行要求每日统计各分支机构的贷款申请量、通过率及客户质量指标（如平均收入、年龄分布）。
执行问题：
任务超时：部分任务执行时间超过 8 小时（正常应为 2-3 小时），频繁触发重试机制，甚至导致集群资源耗尽。
日志异常：Spark 作业日志显示某几个 Task 处理数据量超过 100GB（其他 Task 仅处理 1-2GB），且出现ExecutorLostFailure异常。
监控发现：通过 Hive/Spark Web UI 观察到，** 贷款申请表（loan_application）** 按branch_id分组时，某大型分行（如branch_id=001）的申请量占全量数据的 30% 以上，导致对应 Task 处理压力极大。
```

原因分析

```sql
数据分布不均：
某分行（如branch_id=001）因区域经济发达、业务推广力度大，单日贷款申请量达 50 万笔，远超其他分行（平均 1-2 万笔）。
分区键选择不当：原始 Hive 表按branch_id分区，导致数据集中在少数分区（如branch_id=001的分区数据量达 100GB，其他分区仅 1-2GB）。

SQL 逻辑触发倾斜：
关键 SQL 为：
sql
SELECT 
  branch_id, 
  COUNT(*) AS total_applications,
  AVG(income) AS avg_income,
  SUM(CASE WHEN status = 'APPROVED' THEN 1 ELSE 0 END) AS approved_count
FROM loan_application
JOIN customer_info ON loan_application.customer_id = customer_info.customer_id
JOIN branch_info ON loan_application.branch_id = branch_info.branch_id
GROUP BY branch_id;

问题点：
Join 操作：loan_application表（大表）与customer_info表（中表）按customer_id进行Shuffle Hash Join，但customer_id分布不均（部分高净值客户申请多笔贷款），导致倾斜。
Group By 操作：branch_id=001的申请量过大，触发Reduce阶段的严重负载不均。
```

解决方案

```sql
******************************************
一、架构层优化：调整分区策略
复合分区设计：
将原分区键branch_id改为 **date + branch_id**（如dt=2025-06-16/branch_id=001），通过日期字段分散热点机构的数据。
优势：
每日数据按日期切分，避免历史数据累积导致的单分区膨胀。
若单日某机构数据仍倾斜（如促销活动日），可通过增加branch_id的Bucket数量（如分桶数 = 100）进一步分散。
分桶技术应用：
对loan_application表按customer_id进行分桶（分桶数 = 1000），利用 Hive 的Bucket Map Join优化大表与中表的关联。
配置示例：
sql
CREATE TABLE loan_application (
  application_id STRING,
  customer_id STRING,
  branch_id STRING,
  ...
)
CLUSTERED BY (customer_id) INTO 1000 BUCKETS
STORED AS ORC;

效果：customer_id相同的数据分布在固定桶中，Join时无需全量Shuffle，直接按桶关联，大幅减少倾斜风险。

******************************************
二、SQL 层优化：规避倾斜操作
处理倾斜 Key 的 Join：
问题：customer_info表中部分高净值客户（如customer_id=VIP001）关联到数十万条贷款记录，导致Shuffle阶段单 Task 负载过高。
解决方案：
采样识别倾斜 Key：通过 Hive 的TABLESAMPLE抽取少量数据，统计高频customer_id（如出现次数 > 10 万次）。
sql
CREATE TEMPORARY TABLE skew_keys AS
SELECT customer_id
FROM loan_application
TABLESAMPLE (1 PERCENT)
GROUP BY customer_id
HAVING COUNT(*) > 100000;

拆分倾斜数据：将倾斜 Key 的关联逻辑单独处理，非倾斜部分使用Map Join。
sql
-- 处理倾斜Key（customer_id=VIP001等）
CREATE TEMPORARY TABLE joined_skew AS
SELECT 
  a.*, b.* 
FROM loan_application a
JOIN customer_info b 
ON a.customer_id = b.customer_id
WHERE a.customer_id IN (SELECT customer_id FROM skew_keys);

-- 处理非倾斜Key（使用Map Join）
SET hive.auto.convert.join = true;
SET hive.mapjoin.smalltable.filesize = 1073741824; -- 1GB
CREATE TEMPORARY TABLE joined_non_skew AS
SELECT 
  a.*, b.* 
FROM loan_application a
JOIN customer_info b 
ON a.customer_id = b.customer_id
WHERE a.customer_id NOT IN (SELECT customer_id FROM skew_keys);

-- 合并结果
SELECT ... FROM joined_skew UNION ALL SELECT ... FROM joined_non_skew;

优化 Group By 操作：
启用 Map 端聚合：
sql
SET hive.map.aggr = true; -- 开启Map端局部聚合
SET hive.groupby.mapaggr.checkinterval = 100000; -- 调整聚合触发阈值

分散倾斜 Key 的 Reduce 任务：
sql
SET hive.groupby.skewindata = true; -- 开启倾斜处理模式

原理：
第一阶段：将数据随机分发到多个 Reducer 进行局部聚合（如branch_id=001的数据分散到 100 个 Reducer）。
第二阶段：按真实 Key 进行全局聚合，避免单 Reducer 过载。

******************************************
三、参数层优化：提升资源利用效率
调整 Shuffle 并行度：
Spark 场景：
sql
SET spark.sql.shuffle.partitions = 2000; -- 根据集群规模调整，建议为Executor数量的2-3倍

Hive 场景：
sql
SET hive.exec.reducers.bytes.per.reducer = 1073741824; -- 每个Reducer处理1GB数据

内存与资源配置：
Executor 内存调优：
sql
-- Spark作业提交参数示例
spark-submit --executor-memory 16g --executor-cores 4 --num-executors 100

JVM 堆外内存设置：
sql
SET spark.yarn.executor.memoryOverhead = 4g; -- 避免因数据溢出导致Container OOM

******************************************
四、数据层优化：预处理与清洗
过滤无效数据：
删除测试数据、重复申请记录及异常状态（如status='CANCELLED'且超过 3 个月的记录），减少无效计算量。
sql
CREATE TABLE loan_application_cleaned AS
SELECT *
FROM loan_application
WHERE status NOT IN ('CANCELLED', 'REJECTED') 
  AND application_date >= DATE_SUB(CURRENT_DATE(), 365);

处理空值与长尾 Key（长度较长、内容更具体、搜索量相对较低的关键词短语）：
空值赋随机 Key：
sql
-- 在Join时将NULL值转换为随机字符串，避免集中到一个Reducer
SELECT 
  COALESCE(a.customer_id, CONCAT('NULL_', CAST(RAND() * 1000000 AS STRING))) AS customer_id,
  ...
FROM loan_application a;

长尾 Key 特殊处理：
对出现次数极少的branch_id（如 < 100 次），统一归类为OTHER_BRANCH，减少 Reducer 数量。
实施效果验证
性能指标：
任务耗时：从 8 小时缩短至 1.5 小时，满足 SLA 要求。
资源利用率：集群 CPU 和内存使用率从峰值 90% 降至 60%，YARN 队列阻塞问题消失。
数据分布：
分区均衡性：按date+branch_id分区后，单个分区最大数据量从 100GB 降至 2GB 以下。
Shuffle 阶段：最大 Task 处理数据量从 100GB 降至 200MB，无 Task 超时或失败。
业务价值：
报表生成效率提升，支持业务部门实时分析区域信贷趋势（如某分行促销活动对申请量的影响）。
减少因数据倾斜导致的人工干预，降低运维成本。
总结与最佳实践
预防为主：
分区设计：优先选择均匀分布的业务字段（如日期、地域哈希值）作为分区键，避免直接使用业务主键（如branch_id）。
数据建模：在数仓模型设计阶段（如维度建模），通过代理键（Surrogate Key）和一致性维度减少跨表关联的复杂性。
动态监控：
集成Hue、Grafana等工具，实时监控 Hive/Spark 作业的 Task 分布、数据倾斜程度及资源消耗。
设置告警规则：当单个 Task 处理数据量超过阈值（如 50GB）或作业耗时超过预期 50% 时触发告警。
技术选型适配：
OLAP 引擎：对于高频、低延迟的信贷分析需求（如实时风控），可引入ClickHouse、Doris等 MPP 数据库，规避 Hive/Spark 的 Shuffle 瓶颈。
云原生方案：利用AWS Glue、阿里云 MaxCompute等托管服务，自动处理数据倾斜和资源调度。
```

### 5.hive分区分桶的区别

| **对比维度**     | **分区（Partition）**                                        | **分桶（Bucket）**                                           |
| ---------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| **本质**         | 按字段值将数据文件物理分割成不同目录                         | 按哈希值将数据文件逻辑分割成多个子文件                       |
| **数据组织形式** | 目录级划分，每个分区对应 HDFS 的一个子目录（如 `/dt=20250617/city=北京`） | 文件级划分，数据按哈希规则分配到多个桶文件（如 `part-00000`, `part-00001`） |
| **核心作用**     | 快速过滤大粒度数据，减少数据扫描范围（如按日期、地区筛选）   | 优化 JOIN 效率，提升抽样性能（通过桶间直接匹配）             |
| **适用字段类型** | 常用于离散值、查询高频过滤的字段（如日期 `dt`、省份 `province`） | 常用于 JOIN 条件字段（如用户 ID `user_id`、订单 ID `order_id`） |
| **数据过滤逻辑** | 通过 WHERE 子句直接定位到对应分区目录，避免全表扫描（如 `WHERE dt='20250617'`） | 通过哈希值计算桶编号，加速数据匹配（如 `hash(user_id) % 10` 定位到 10 个桶之一） |
| **对存储的影响** | 新增分区会创建新目录，分区过多可能导致 HDFS 目录爆炸（建议控制在万级以内） | 桶数固定，数据动态分配到桶中，文件数由桶数决定（如 CLUSTERED BY...INTO 100 BUCKETS） |
| **典型应用场景** | - 日志分析（按日期分区） - 地域报表（按省份分区） - 历史数据归档（按年月分区） | - 用户行为分析（按 user_id 分桶加速 JOIN） - AB 测试（按桶抽样确保随机性） - 大表 JOIN 优化 |
| **性能特点**     | 大幅提升过滤效率，但分区过细会增加元数据负担                 | 提升 JOIN 和抽样性能，对小表可能增加额外开销（需权衡桶数）   |
| **创建语法示例** | CREATE TABLE logs user_id INT, event_type STRING) PARTITIONED BY (dt STRING); | CREATE TABLE users ( user_id INT, name STRING) CLUSTERED BY (user_id) INTO 10 BUCKETS; |

### 6.内部表和外部表的区别

| **对比项**   | **内部表**                    | **外部表**                  |
| ------------ | ----------------------------- | --------------------------- |
| **数据管理** | Hive 管理，删除表时数据被删除 | HDFS 管理，删除表时数据保留 |
| **创建方式** | 无需 `EXTERNAL` 关键字        | 必须使用 `EXTERNAL` 关键字  |
| **数据位置** | 默认在 `/user/hive/warehouse` | 通过 `LOCATION` 指定路径    |
| **使用场景** | 临时数据或中间结果            | 引用已有 HDFS 数据          |
| **元数据**   | Hive 管理元数据和数据         | Hive 仅管理元数据           |

### 7.拉链表(缓慢变化维)

####  7.1 缓慢变化维      

```sql
概念:在数据仓库领域，缓慢变化维（Slowly Changing Dimensions，SCD）是一种极为关键的技术。它主要用于应对维度表中的数据随时间发生缓慢变化的情况，其核心目标是在维度表中保留历史数据，从而支持对历史信息的查询与分析

实际应用中常用拉链表来处理缓慢变化维的问题
```

####   7.2 拉链表

```
拉链表（Temporal Table）是一种数据仓库技术，用于存储和管理维度数据的历史变化。它通过在表中添加生效时间和失效时间两个字段，将维度表的所有变化记录串联起来，形成一个 “拉链” 结构，从而高效地保留历史状态，同时避免占用过多存储空间。

核心概念:
生效时间（Start Date）：记录当前数据状态的开始时间。
失效时间（End Date）：记录当前数据状态的结束时间。通常使用特殊值（如9999-12-31）表示 “当前有效”。
当前记录：失效时间为最大值的记录，表示当前最新状态。
历史记录：失效时间为具体日期的记录，表示过去某个时间段的状态。

一般操作步骤(文字表述)
1.在原表的基础上新增两个字段:一般是start_date 开始时间,end_date结束时间
2.开链操作:首次导入时,全量导入,将数据的生效时间设置为原表中的日期字段的时间,end_date设置为9999-12-31
3.闭链操作:后续新增数据时,将新数据的start_date设置为新的插入的时间(什么时候新增的,就设置为这个时间),并将老数据失效,一般失效日期=当前日期 - 1 ,比如今天是2025-06-18,就将失效时间设置为2025-06-17

```

##### 7.2.1 常用操作步骤

######       7.2.1.1  表结构设计

```sql
CREATE TABLE dim_customer (
  customer_id INT,              -- 业务主键
  name STRING,                  -- 客户名称
  address STRING,               -- 地址
  start_date DATE,              -- 生效时间
  end_date DATE,                -- 失效时间
  is_current BOOLEAN            -- 是否当前记录标志
);

```

######      7.2.1.2  初始化拉链表

```sql
从源表加载初始数据，设置生效时间为历史日期，失效时间为最大值：
INSERT INTO dim_customer (customer_id, name, address, start_date, end_date, is_current)
SELECT 
    customer_id,
    name,
    address,
    '2020-01-01' AS start_date,    -- 历史起始日期
    '9999-12-31' AS end_date,      -- 默认当前有效
    true AS is_current
FROM source_customer;

```

######       7.2.1.3 每日增量更新（核心逻辑）

```sql
假设每天需要处理新增和变更的数据，步骤如下：

3.1 获取当日变化数据
-- 假设source_customer为每日增量表，包含最新状态
CREATE TEMPORARY TABLE daily_changes AS
SELECT 
  s.customer_id,
  s.name,
  s.address,
  current_date() AS effective_date
FROM source_customer s
LEFT JOIN dim_customer d 
  ON s.customer_id = d.customer_id AND d.is_current = true
WHERE 
  d.customer_id IS NULL            -- 新增记录
  OR (d.name <> s.name OR d.address <> s.address);  -- 变更记录
  
--3.2 更新历史记录的失效时间
   将当前有效记录的失效时间更新为昨日（effective_date - 1）：
UPDATE dim_customer 
SET 
    end_date = date_sub(effective_date, 1),
    is_current = false
WHERE 
    customer_id IN (SELECT customer_id FROM daily_changes)
    AND is_current = true;
  
3.3 插入新记录
-- 将当日变化数据插入拉链表，生效时间为当日，失效时间为最大值：
INSERT INTO dim_customer (customer_id, name, address, start_date, end_date, is_current)
SELECT 
   customer_id,
    name,
    address,
    effective_date AS start_date,
    '9999-12-31' AS end_date,
    true AS is_current
FROM daily_changes;
```

###### 7.2.1.4  查询历史数据

```sql
--1. 查询某个时间点的客户状态：
SELECT * 
FROM dim_customer 
WHERE 
    customer_id = 123 
    AND '2023-05-15' BETWEEN start_date AND end_date;
-- 2.查询客户的所有历史变更：
SELECT * 
FROM dim_customer 
WHERE customer_id = 123 
ORDER BY start_date;
```

##### 7.2.2 拉链表的优缺点

```sql
优点：
存储空间比 SCD Type 2 更高效（只存储变化点）。
支持任意时间点的历史查询。
增量更新性能较好。

缺点：
实现逻辑较复杂，需要定期维护（如清理过旧数据）。
查询时需要考虑时间范围条件，增加 SQL 复杂度。


```

##### 7.2.3  适用场景

```sql
维度数据变化频率中等：既不想频繁新增记录（如 SCD2），又需要保留历史。

历史状态追溯需求强烈：如金融、电信等行业的客户信息变化追踪。

数据量较大：需要在存储空间和历史查询需求之间平衡。

```

##### 7.2.4  注意事项

```sql
时间粒度：通常使用天作为时间单位，避免使用精确到时分秒的时间戳，以简化逻辑。

数据一致性：确保源数据的变更被正确捕获，避免漏处理或重复处理。

分区优化：对于大数据量的拉链表，可按时间字段分区以提高查询性能。

```

### 8.一条hive  SQL语句执行的底层原理

```sql
一、SQL 解析与语义分析
词法与语法解析
Hive 使用Antlr工具将 SQL 语句转换为抽象语法树（AST），检查 SQL 的语法正确性。例如，解析SELECT * FROM table时，会识别出关键字、表名、列名等元素。
若语法错误（如缺少分号、表名拼写错误），解析阶段会直接报错。
语义分析
验证表和列是否存在：通过查询 Hive 的元数据存储（通常是 MySQL），确认表结构、分区信息等。
数据类型检查：例如，验证WHERE age > 18中age是否为数值类型。
权限校验：检查用户是否有表的查询或修改权限。

二、逻辑计划生成
逻辑优化
将 AST 转换为逻辑执行计划（Logical Plan），描述 SQL 的抽象执行步骤，不涉及具体物理实现。
常见优化包括：
谓词下推（Predicate Pushdown）：将过滤条件（如WHERE子句）尽可能提前执行，减少数据处理量。
投影下推（Projection Pushdown）：仅选择需要的列，避免读取冗余数据。
合并操作：合并相邻的JOIN或AGGREGATION操作，减少中间结果。
逻辑计划示例
对于SELECT dept, COUNT(*) FROM employees WHERE age > 30 GROUP BY dept，逻辑计划可能包含：
扫描employees表
过滤age > 30的记录
按dept分组并计数
输出结果

三、物理计划生成
物理优化与任务拆分
将逻辑计划转换为物理执行计划（Physical Plan），确定具体的分布式计算操作（如 MapReduce、Spark 任务）。
物理优化考虑集群资源、数据分布等因素，例如：
选择合适的文件格式（如 ORC、Parquet）和压缩方式。
确定数据分片（Split）策略，将大表拆分为多个任务并行处理。
优化JOIN方式：根据表大小选择广播 JOIN（小表广播到所有节点）或排序合并 JOIN（大表排序后合并）。
任务阶段划分
复杂 SQL 可能拆分为多个阶段（Stage），例如：
Map 阶段：处理数据分片，执行过滤、映射等操作。
Shuffle 阶段：在节点间传输数据（如分组聚合时，相同 Key 的数据会被发送到同一 Reducer）。
Reduce 阶段：汇总 Map 结果，执行最终聚合或 JOIN。

四、执行引擎与分布式计算
执行引擎选择
Hive 支持多种执行引擎：
MapReduce：传统默认引擎，适合批处理，但启动开销大、延迟高。
Tez：基于 DAG（有向无环图）的引擎，优化了 MapReduce 的流水线操作，减少中间磁盘读写。
Spark：内存计算引擎，适合迭代计算和交互式查询，需配置hive.execution.engine=spark。
分布式执行流程（以 MapReduce 为例）
Map 阶段：
输入数据被分割为多个块（Block），每个 Map 任务处理一块数据。
执行过滤、转换（如将age > 30的记录筛选出来）。
对数据按 Key（如dept）分组，输出中间键值对。
Shuffle 阶段：
Map 任务的输出按 Key 排序，并通过网络传输到对应的 Reduce 节点。
数据在 Reduce 节点合并，避免重复处理。
Reduce 阶段：
对同一 Key 的所有值执行聚合（如COUNT(*)）。
输出最终结果，可能写入 HDFS 或返回给客户端。

五、结果处理与返回
结果收集与存储
Reduce 任务的输出结果会被收集到 Driver 节点（提交 SQL 的节点），或直接写入 HDFS 指定路径。
若 SQL 包含LIMIT子句，Driver 会在收集到足够数据后提前终止任务。
客户端交互
通过 Hive CLI、Beeline 或 JDBC/ODBC 接口将结果返回给用户，支持格式化输出（如表格、CSV）。

六、关键优化点与性能影响
数据本地化（Data Locality）
任务优先分配到存储数据的节点，减少网络传输开销。
向量化执行（Vectorized Execution）
新引擎支持按批次处理数据（而非逐行处理），减少函数调用开销，提升 CPU 利用率。
动态分区与分区剪枝
若表按日期分区，WHERE date = '2025-06-20'会直接跳过其他分区，大幅减少扫描数据量。
内存管理
Hive 通过hive.tez.java.opts等参数控制任务内存，避免 OOM（内存溢出）。
```



# 三 Oralce（关系型数据库、传统数仓相关）

### 1.oracle调优

1.查看执行计划（explain plan for 查询语句）

SELECT * FROM TABLE(dbms_xplan.display); 查看是否是全表查询（**TABLE ACCESS FULL**）

2.给数据量非常大的表格建分区

3.给查询的字段建索引，检查是否存在索引失效的情况

4.表连接：小表left join 大表，防止数据冗余

5.优化语法（用exists替换in，少用distinct去重，减少子查询嵌套（改用with as 公共表达式的写法或者用join），避免使用order by 全局排序，过滤条件中有or可能会导致表格被重复读取）

6.写存储过程（增加分区，更新增量数据），减少IO次数

### 2.索引

#### 2.1 索引种类

| 索引类型                  | 特点与应用场景                                               |
| ------------------------- | ------------------------------------------------------------ |
| *B*-Tree 索引（一般索引） | 默认类型，适用于唯一性强、等值/范围查询                      |
| **位图索引**              | 适用于**低基数字段**（如性别、状态码），字段值类型有限且固定 |
| **函数索引**              | 对列上的函数结果建索引，如`UPPER(name)`、`TO_CHAR(date,'yyyymm')` |
| **组合索引**              | 多个列一起建索引，适用于多条件联合查询，需满足最左原则       |
| **唯一索引**              | 保证列唯一性（自动用于主键、唯一约束）                       |
| 主键索引                  | 创建主键的时候自动创建                                       |
| **反向键索引**            | 不常用                                                       |
| **分区索引**              | 针对分区表建索引，可为全局索引/局部索引                      |
| 覆盖索引                  | 包含全部字段的索引                                           |

#### 2.2 索引失效的情况

1. 索引列参与运算或函数处理
2. 使用不等于查询
3. 使用NOT、NOT IN、NOT LIKE等否定操作
4. 使用OR条件不当
    -- 当OR条件中有一列无索引时，整个查询可能无法使用索引
    -- 如果涉及到的字段都有索引，则索引不会失效
5. 隐式类型转换
    -- 假设user_id是字符串类型但存储数字
    SELECT * FROM users WHERE user_id = 123;  -- 数字与字符串比较导致类型转换
6. 使用前导通配符的LIKE查询
7. 复合索引未遵循最左前缀原则
8. 数据分布不均匀
    当索引列的值区分度很低时(如性别列)，优化器可能选择全表扫描
9. 索引列使用IS NULL或IS NOT NULL
10. 查询返回大量数据
    当查询需要返回表中大部分数据时(通常超过20-30%)，优化器可能选择全表扫描

### 3.事务

#### 3.1 事务是什么

事务是oracle(数据库)中一组原子操作的集合，用于保证数据的一致性和完整性，要么全部成功提交（COMMIT），要么全部撤销回滚（ROLLBACK）

#### 3.2 事务的四大特性（ACID）

| 特性   | 含义                                                         |
| ------ | ------------------------------------------------------------ |
| 原子性 | 所有语句要么全部成功要么全部失败                             |
| 一致性 | 事务将数据库从一个一致状态转变为另一个一致状态 <br />所有约束、触发器等在事务完成后必须保持有效 |
| 隔离性 | 多事务并发不互相干扰                                         |
| 持久性 | 一旦事务提交，其结果永久保存在数据库中                       |

#### 3.3 Oracle 特有的事务特性

1. **保存点(Savepoints)**：允许在事务中设置标记点，可以回滚到特定保存点而非整个事务
2. **分布式事务支持**：可以跨多个数据库执行分布式事务，使用两阶段提交协议
3. **自治事务(Autonomous Transactions)**：允许在事务中创建独立子事务，可以独立提交或回滚
4. **事务命名**：可以为事务分配名称，便于监控和管理
5. **只读事务**：可以创建只读事务，确保查询结果的一致性
6. **延迟约束检查**：可以将某些约束检查延迟到事务提交时执行

#### 3.4 应用层面（ETL）

在数据加载和转换过程中

- 使用事务的**原子性**确保整批数据要么全部加载成功，要么全部回滚
- 通过**保存点**实现分阶段回滚（如加载100万条记录时，每10万条设置一个保存点savepoint）
- 例如：银行夜间批量加载客户交易数据时，确保所有相关表（交易表、账户余额表等）同时更新或回滚

处理缓慢变化维度（也就是拉链表）时

- 使用事务确保维度历史记录和当前记录的**一致性**更新
- 插入新记录和标记旧记录为失效必须在同一事务中
- 例如：处理客户地址变更时，新旧地址记录要保持事务一致性

### 4.存储过程（举例）

   #### 4.1 文字表述

```
我来说下这个信贷风险评估的存储过程的程序是怎么运作的，就像拼拼图一样，把客户的各种信息凑一起算出风险等级，咱分步骤慢慢说：
整体流程好比流水线作业
这个程序就像工厂的流水线，从收集客户资料开始，一步步加工数据，最后产出每个客户的风险评分和贷款分类。全程会记录开始和结束时间，每步都报出处理了多少条数据，要是中间出错还能回退，保证数据不出岔子。
步骤 1：先整理客户的基本资料
从客户信息库里把有效的客户挑出来（踢掉那些无效的），按年龄分组，比如 25-34 岁算一组，还把手机号里的非数字字符全去掉（比如把 “138-0000-1234” 变成 “13800001234”）。像 25-44 岁的客户算 “黄金年龄”，后面打分时会多给点分。
步骤 2：统计每个客户的贷款申请情况
把贷款申请表和客户资料表拼在一起，按客户分组算这些数：

总共申请过几次贷款（比如小王去年申请了 3 次房贷）
批下来几次、拒绝几次（比如 3 次申请里批了 2 次）
申请金额的总和、平均数和最大值（比如总共申请了 100 万，平均每次 33 万）
审批花了多久（最快 1 天，最慢 5 天，平均 3 天）
按贷款用途分类（比如经营贷款 1 次，消费贷款 2 次）
步骤 3：看看客户的还款表现咋样
用还款记录和客户资料关联起来，按客户分组算这些指标：

总共还了多少次钱、还了多少钱（比如小王还了 5 次，总共还了 20 万）
应该还的总额、逾期了多少次（比如应还 30 万，逾期了 2 次）
最长逾期多少天、平均逾期多少天（比如最长逾期 20 天，平均 10 天）
不良债务次数、总共逾期多少钱（比如有 1 次不良记录，逾期 5 万）
逾期率和不良率（比如逾期金额占应还金额的 10%）
步骤 4：把征信数据加进来看看
从征信系统里捞每个客户最新的征信报告，把信用分转换成等级：

850 分以上是 A+，800-849 分是 A，一直到 600 分以下是 D 级
还会取征信时长、违约记录数、近 1 年查询次数这些信息（比如征信时长 5 年，无违约记录）
步骤 5：给客户算个风险评分
把前面算的所有数据拼在一起，从 8 个方面打分：

年龄分：25-44 岁给 25 分，45 岁以上 20 分，其他 15 分（年轻人和中年人更分高）
收入分：高收入 20 分，中等 15 分，低收入 10 分（收入高的更靠谱）
教育分：本科以上 15 分，其他 10 分（学历高的加分）
申请频率分：申请次数越少分越高（比如 1 次以下得 15 分，5 次以上只给 5 分）
审批通过率分：批下来 80% 以上得 15 分，50% 以下只给 5 分（通过率高说明资质好）
逾期次数分：没逾期得 20 分，逾期 2 次以下 15 分，5 次以上 0 分（逾期越少分越高）
最长逾期天数分：没逾期 20 分，30 天内 15 分，90 天以上 0 分（逾期天数短的分高）
征信分：信用分 ×0.05，最高 30 分（征信越好分越高）

把这些分数加起来：120 分以上是低风险（靠谱客户），90-119 分是中风险（得留意），90 分以下是高风险（借钱要小心）。
步骤 6：把贷款分成 5 类风险等级
根据还款情况和客户风险分，把每笔贷款归到 5 类里：

正常类：没逾期，客户风险低 / 中，且还了 80% 以上的钱（比如小王的房贷正常还着）
关注类：逾期不超过 2 次 / 不超过 30 天，或者客户是高风险，或者只还了不到 80%（比如小李逾期了 1 次，得盯着）
次级类：逾期 3-5 次 / 逾期 31-90 天，或者只还了不到 90%（比如小张逾期了 4 次，有点危险）
可疑类：逾期 6-10 次 / 逾期 91-180 天，或者逾期金额超过一半（比如小赵逾期了 7 次，可能还不上）
损失类：基本收不回来的钱（比如小钱跑路了，贷款打水漂）

同时根据分类算损失率（正常 1%，关注 5%，次级 25%，可疑 50%，损失 95%），比如当前欠 100 万，次级类要算 25 万的损失。
步骤 7：把所有结果存到一张表里
最后把客户的基本信息、申请记录、还款情况、征信评分、风险等级、贷款分类全拼到一张表里（dwd_credit_risk_evaluation）。要是存的时候出错了，程序会自动回退，保证数据没错。
这个流程的核心难点
数据拼接：要把 5 张表（客户、申请、还款、征信、贷款账户）的信息拼起来
评分规则：8 个维度打分，每个维度都有具体标准
分类逻辑：贷款分类要同时看逾期次数、天数、还款比例等多个条件
性能优化：用临时表减少重复计算，按批次处理数据，避免卡壳
防错机制：全程有 “撤销” 功能，出错了能回到之前的状态

这套流程把客户从借钱到还款的所有表现都算进去，银行能用这些结果监控风险、给客户分类，还能应付监管部门的检查。
```

#### 4.2 代码举例

```sql
--举例说明
--信贷风险评估数据处理存储过程


CREATE OR REPLACE PROCEDURE credit_risk_evaluation(
    IN p_cutoff_date DATE,    -- 数据截止日期
    IN p_batch_id VARCHAR(32) -- 批次ID，用于日志追踪
)
LANGUAGE plpgsql AS $$
DECLARE
    v_start_time TIMESTAMP;
    v_end_time TIMESTAMP;
    v_record_count INT;
    v_error_msg TEXT;
BEGIN
    v_start_time := CURRENT_TIMESTAMP;
    RAISE INFO '批次 % 信贷风险评估开始: %', p_batch_id, v_start_time;
    
    -- ============== 步骤1: 准备客户基础信息 ==============
    RAISE INFO '步骤1: 准备客户基础信息';
    DROP TABLE IF EXISTS tmp_customer_base;
    CREATE TEMP TABLE tmp_customer_base AS
    SELECT 
        cust_id,
        gender,
        age,
        CASE 
            WHEN age < 25 THEN '18-24'
            WHEN age BETWEEN 25 AND 34 THEN '25-34'
            WHEN age BETWEEN 35 AND 44 THEN '35-44'
            WHEN age BETWEEN 45 AND 54 THEN '45-54'
            ELSE '55+' 
        END AS age_group,
        education_level,
        income_level,
        occupation,
        credit_card_count,
        loan_count,
        REGEXP_REPLACE(mobile, '[^0-9]', '', 'g') AS normalized_mobile, -- 手机号标准化
        created_at
    FROM ods_customer_info
    WHERE is_valid = 1
      AND created_at <= p_cutoff_date;
    
    GET DIAGNOSTICS v_record_count = ROW_COUNT;
    RAISE INFO '步骤1完成，处理 % 条客户记录', v_record_count;
    
    -- ============== 步骤2: 计算贷款申请特征 ==============
    RAISE INFO '步骤2: 计算贷款申请特征';
    DROP TABLE IF EXISTS tmp_loan_app_features;
    CREATE TEMP TABLE tmp_loan_app_features AS
    SELECT 
        la.cust_id,
        COUNT(la.app_id) AS total_applications,
        SUM(CASE WHEN la.app_status = 'approved' THEN 1 ELSE 0 END) AS approved_count,
        SUM(CASE WHEN la.app_status = 'rejected' THEN 1 ELSE 0 END) AS rejected_count,
        SUM(la.loan_amount) AS total_loan_amount,
        AVG(la.loan_amount) AS avg_loan_amount,
        MAX(la.loan_amount) AS max_loan_amount,
        MIN(EXTRACT(EPOCH FROM (la.approve_time - la.apply_time)) / 3600) AS min_approval_hours, -- 最短审批时长
        MAX(EXTRACT(EPOCH FROM (la.approve_time - la.apply_time)) / 3600) AS max_approval_hours, -- 最长审批时长
        AVG(EXTRACT(EPOCH FROM (la.approve_time - la.apply_time)) / 3600) AS avg_approval_hours, -- 平均审批时长
        SUM(CASE WHEN la.loan_purpose = 'business' THEN 1 ELSE 0 END) AS business_loan_count,
        SUM(CASE WHEN la.loan_purpose = 'consumption' THEN 1 ELSE 0 END) AS consumption_loan_count,
        SUM(CASE WHEN la.loan_purpose = 'mortgage' THEN 1 ELSE 0 END) AS mortgage_loan_count
    FROM ods_loan_application la
    JOIN tmp_customer_base cb ON la.cust_id = cb.cust_id
    WHERE la.apply_time <= p_cutoff_date
    GROUP BY la.cust_id;
    
    GET DIAGNOSTICS v_record_count = ROW_COUNT;
    RAISE INFO '步骤2完成，处理 % 条贷款申请记录', v_record_count;
    
    -- ============== 步骤3: 计算还款行为特征 ==============
    RAISE INFO '步骤3: 计算还款行为特征';
    DROP TABLE IF EXISTS tmp_repayment_features;
    CREATE TEMP TABLE tmp_repayment_features AS
    SELECT 
        rp.cust_id,
        COUNT(rp.repayment_id) AS total_repayments,
        SUM(rp.repayment_amount) AS total_repayment_amount,
        SUM(rp.due_amount) AS total_due_amount,
        SUM(CASE WHEN rp.is_overdue = 1 THEN 1 ELSE 0 END) AS overdue_count,
        SUM(CASE WHEN rp.overdue_days > 30 THEN 1 ELSE 0 END) AS serious_overdue_count,
        MAX(rp.overdue_days) AS max_overdue_days,
        AVG(rp.overdue_days) FILTER (WHERE rp.overdue_days > 0) AS avg_overdue_days, -- 仅计算逾期记录的平均值
        SUM(CASE WHEN rp.is_bad_debt = 1 THEN 1 ELSE 0 END) AS bad_debt_count,
        SUM(rp.overdue_amount) AS total_overdue_amount,
        -- 逾期率计算
        SUM(CASE WHEN rp.is_overdue = 1 THEN rp.due_amount ELSE 0 END) / NULLIF(SUM(rp.due_amount), 0) AS overdue_rate,
        -- 不良率计算
        SUM(CASE WHEN rp.is_bad_debt = 1 THEN rp.due_amount ELSE 0 END) / NULLIF(SUM(rp.due_amount), 0) AS bad_debt_rate
    FROM ods_repayment_record rp
    JOIN tmp_customer_base cb ON rp.cust_id = cb.cust_id
    WHERE rp.repayment_date <= p_cutoff_date
    GROUP BY rp.cust_id;
    
    GET DIAGNOSTICS v_record_count = ROW_COUNT;
    RAISE INFO '步骤3完成，处理 % 条还款记录', v_record_count;
    
    -- ============== 步骤4: 整合外部征信数据 ==============
    RAISE INFO '步骤4: 整合外部征信数据';
    DROP TABLE IF EXISTS tmp_credit_bureau;
    CREATE TEMP TABLE tmp_credit_bureau AS
    SELECT 
        cb.cust_id,
        cb.credit_score,
        cb.credit_history_length,
        cb.public_record_count,
        cb.query_count_3m,
        cb.query_count_6m,
        cb.query_count_12m,
        cb.outstanding_loans,
        cb.total_outstanding_amount,
        cb.max_delinquency,
        CASE 
            WHEN cb.credit_score >= 850 THEN 'A+'
            WHEN cb.credit_score >= 800 THEN 'A'
            WHEN cb.credit_score >= 750 THEN 'B+'
            WHEN cb.credit_score >= 700 THEN 'B'
            WHEN cb.credit_score >= 650 THEN 'C+'
            WHEN cb.credit_score >= 600 THEN 'C'
            ELSE 'D'
        END AS credit_grade
    FROM ext_credit_bureau cb
    JOIN tmp_customer_base cb ON cb.cust_id = cb.cust_id
    WHERE cb.report_date = (
        SELECT MAX(report_date) 
        FROM ext_credit_bureau 
        WHERE cust_id = cb.cust_id 
          AND report_date <= p_cutoff_date
    ); -- 取最近的征信报告
    
    GET DIAGNOSTICS v_record_count = ROW_COUNT;
    RAISE INFO '步骤4完成，整合 % 条征信记录', v_record_count;
    
    -- ============== 步骤5: 计算行为评分卡 ==============
    RAISE INFO '步骤5: 计算行为评分卡';
    DROP TABLE IF EXISTS tmp_behavior_score;
    CREATE TEMP TABLE tmp_behavior_score AS
    SELECT 
        cb.cust_id,
        -- 基础特征评分 (权重总和为100)
        CASE 
            WHEN cb.age BETWEEN 25 AND 44 THEN 25  -- 黄金年龄区间
            WHEN cb.age >= 45 THEN 20
            ELSE 15
        END AS age_score,
        
        CASE 
            WHEN cb.income_level = 'high' THEN 20
            WHEN cb.income_level = 'medium' THEN 15
            ELSE 10
        END AS income_score,
        
        CASE 
            WHEN cb.education_level IN ('本科', '硕士', '博士') THEN 15
            ELSE 10
        END AS education_score,
        
        -- 信贷历史评分
        CASE 
            WHEN la.total_applications > 5 THEN 5
            WHEN la.total_applications > 3 THEN 8
            WHEN la.total_applications > 1 THEN 10
            ELSE 15
        END AS application_frequency_score,
        
        CASE 
            WHEN la.approved_count / NULLIF(la.total_applications, 0) >= 0.8 THEN 15
            WHEN la.approved_count / NULLIF(la.total_applications, 0) >= 0.5 THEN 10
            ELSE 5
        END AS approval_rate_score,
        
        -- 还款行为评分
        CASE 
            WHEN rp.overdue_count = 0 THEN 20
            WHEN rp.overdue_count <= 2 THEN 15
            WHEN rp.overdue_count <= 5 THEN 10
            ELSE 0
        END AS overdue_score,
        
        CASE 
            WHEN rp.max_overdue_days = 0 THEN 20
            WHEN rp.max_overdue_days <= 30 THEN 15
            WHEN rp.max_overdue_days <= 60 THEN 10
            ELSE 0
        END AS max_overdue_days_score,
        
        -- 征信局评分
        LEAST(GREATEST(cb.credit_score * 0.05, 0), 30) AS credit_bureau_score,
        
        -- 总分计算 (满分为150分)
        (
            CASE WHEN cb.age BETWEEN 25 AND 44 THEN 25 WHEN cb.age >= 45 THEN 20 ELSE 15 END +
            CASE WHEN cb.income_level = 'high' THEN 20 WHEN cb.income_level = 'medium' THEN 15 ELSE 10 END +
            CASE WHEN cb.education_level IN ('本科', '硕士', '博士') THEN 15 ELSE 10 END +
            CASE WHEN la.total_applications > 5 THEN 5 WHEN la.total_applications > 3 THEN 8 WHEN la.total_applications > 1 THEN 10 ELSE 15 END +
            CASE WHEN la.approved_count / NULLIF(la.total_applications, 0) >= 0.8 THEN 15 WHEN la.approved_count / NULLIF(la.total_applications, 0) >= 0.5 THEN 10 ELSE 5 END +
            CASE WHEN rp.overdue_count = 0 THEN 20 WHEN rp.overdue_count <= 2 THEN 15 WHEN rp.overdue_count <= 5 THEN 10 ELSE 0 END +
            CASE WHEN rp.max_overdue_days = 0 THEN 20 WHEN rp.max_overdue_days <= 30 THEN 15 WHEN rp.max_overdue_days <= 60 THEN 10 ELSE 0 END +
            LEAST(GREATEST(cb.credit_score * 0.05, 0), 30)
        ) AS total_score,
        
        -- 风险等级分类
        CASE 
            WHEN (
                CASE WHEN cb.age BETWEEN 25 AND 44 THEN 25 WHEN cb.age >= 45 THEN 20 ELSE 15 END +
                CASE WHEN cb.income_level = 'high' THEN 20 WHEN cb.income_level = 'medium' THEN 15 ELSE 10 END +
                CASE WHEN cb.education_level IN ('本科', '硕士', '博士') THEN 15 ELSE 10 END +
                CASE WHEN la.total_applications > 5 THEN 5 WHEN la.total_applications > 3 THEN 8 WHEN la.total_applications > 1 THEN 10 ELSE 15 END +
                CASE WHEN la.approved_count / NULLIF(la.total_applications, 0) >= 0.8 THEN 15 WHEN la.approved_count / NULLIF(la.total_applications, 0) >= 0.5 THEN 10 ELSE 5 END +
                CASE WHEN rp.overdue_count = 0 THEN 20 WHEN rp.overdue_count <= 2 THEN 15 WHEN rp.overdue_count <= 5 THEN 10 ELSE 0 END +
                CASE WHEN rp.max_overdue_days = 0 THEN 20 WHEN rp.max_overdue_days <= 30 THEN 15 WHEN rp.max_overdue_days <= 60 THEN 10 ELSE 0 END +
                LEAST(GREATEST(cb.credit_score * 0.05, 0), 30)
            ) >= 120 THEN '低风险'
            WHEN (
                CASE WHEN cb.age BETWEEN 25 AND 44 THEN 25 WHEN cb.age >= 45 THEN 20 ELSE 15 END +
                CASE WHEN cb.income_level = 'high' THEN 20 WHEN cb.income_level = 'medium' THEN 15 ELSE 10 END +
                CASE WHEN cb.education_level IN ('本科', '硕士', '博士') THEN 15 ELSE 10 END +
                CASE WHEN la.total_applications > 5 THEN 5 WHEN la.total_applications > 3 THEN 8 WHEN la.total_applications > 1 THEN 10 ELSE 15 END +
                CASE WHEN la.approved_count / NULLIF(la.total_applications, 0) >= 0.8 THEN 15 WHEN la.approved_count / NULLIF(la.total_applications, 0) >= 0.5 THEN 10 ELSE 5 END +
                CASE WHEN rp.overdue_count = 0 THEN 20 WHEN rp.overdue_count <= 2 THEN 15 WHEN rp.overdue_count <= 5 THEN 10 ELSE 0 END +
                CASE WHEN rp.max_overdue_days = 0 THEN 20 WHEN rp.max_overdue_days <= 30 THEN 15 WHEN rp.max_overdue_days <= 60 THEN 10 ELSE 0 END +
                LEAST(GREATEST(cb.credit_score * 0.05, 0), 30)
            ) >= 90 THEN '中风险'
            ELSE '高风险'
        END AS risk_level
    FROM tmp_customer_base cb
    LEFT JOIN tmp_loan_app_features la ON cb.cust_id = la.cust_id
    LEFT JOIN tmp_repayment_features rp ON cb.cust_id = rp.cust_id
    LEFT JOIN tmp_credit_bureau cr ON cb.cust_id = cr.cust_id;
    
    GET DIAGNOSTICS v_record_count = ROW_COUNT;
    RAISE INFO '步骤5完成，生成 % 条评分记录', v_record_count;
    
    -- ============== 步骤6: 贷款五级分类 ==============
    RAISE INFO '步骤6: 贷款五级分类';
    DROP TABLE IF EXISTS tmp_loan_classification;
    CREATE TEMP TABLE tmp_loan_classification AS
    SELECT 
        la.cust_id,
        la.loan_id,
        la.loan_amount,
        la.loan_term,
        la.loan_type,
        la.disbursement_date,
        la.maturity_date,
        la.current_balance,
        COALESCE(rp.total_repayment_amount, 0) AS total_repayment_amount,
        COALESCE(rp.total_overdue_amount, 0) AS total_overdue_amount,
        COALESCE(rp.overdue_count, 0) AS overdue_count,
        COALESCE(rp.max_overdue_days, 0) AS max_overdue_days,
        bs.risk_level AS customer_risk_level,
        
        -- 五级分类逻辑
        CASE 
            -- 正常类: 借款人能够履行合同，没有足够理由怀疑贷款本息不能按时足额偿还
            WHEN COALESCE(rp.overdue_count, 0) = 0 
                AND COALESCE(rp.max_overdue_days, 0) = 0 
                AND bs.risk_level IN ('低风险', '中风险')
                AND la.current_balance / la.loan_amount <= 0.8
            THEN '正常'
            
            -- 关注类: 尽管借款人目前有能力偿还贷款本息，但存在一些可能对偿还产生不利影响的因素
            WHEN (COALESCE(rp.overdue_count, 0) <= 2 AND COALESCE(rp.max_overdue_days, 0) <= 30)
                OR bs.risk_level = '高风险'
                OR la.current_balance / la.loan_amount > 0.8
            THEN '关注'
            
            -- 次级类: 借款人的还款能力出现明显问题，完全依靠其正常营业收入无法足额偿还贷款本息，即使执行担保，也可能会造成一定损失
            WHEN (COALESCE(rp.overdue_count, 0) > 2 AND COALESCE(rp.overdue_count, 0) <= 5)
                OR (COALESCE(rp.max_overdue_days, 0) > 30 AND COALESCE(rp.max_overdue_days, 0) <= 90)
                OR la.current_balance / la.loan_amount > 0.9
            THEN '次级'
            
            -- 可疑类: 借款人无法足额偿还贷款本息，即使执行担保，也肯定要造成较大损失
            WHEN (COALESCE(rp.overdue_count, 0) > 5 AND COALESCE(rp.overdue_count, 0) <= 10)
                OR (COALESCE(rp.max_overdue_days, 0) > 90 AND COALESCE(rp.max_overdue_days, 0) <= 180)
                OR rp.total_overdue_amount / la.current_balance > 0.5
            THEN '可疑'
            
            -- 损失类: 在采取所有可能的措施或一切必要的法律程序之后，本息仍然无法收回，或只能收回极少部分
            ELSE '损失'
        END AS loan_classification,
        
        -- 计算预计损失率 (简化模型)
        CASE 
            WHEN CASE 
                WHEN COALESCE(rp.overdue_count, 0) = 0 
                    AND COALESCE(rp.max_overdue_days, 0) = 0 
                    AND bs.risk_level IN ('低风险', '中风险')
                    AND la.current_balance / la.loan_amount <= 0.8
                THEN '正常'
                WHEN (COALESCE(rp.overdue_count, 0) <= 2 AND COALESCE(rp.max_overdue_days, 0) <= 30)
                    OR bs.risk_level = '高风险'
                    OR la.current_balance / la.loan_amount > 0.8
                THEN '关注'
                WHEN (COALESCE(rp.overdue_count, 0) > 2 AND COALESCE(rp.overdue_count, 0) <= 5)
                    OR (COALESCE(rp.max_overdue_days, 0) > 30 AND COALESCE(rp.max_overdue_days, 0) <= 90)
                    OR la.current_balance / la.loan_amount > 0.9
                THEN '次级'
                WHEN (COALESCE(rp.overdue_count, 0) > 5 AND COALESCE(rp.overdue_count, 0) <= 10)
                    OR (COALESCE(rp.max_overdue_days, 0) > 90 AND COALESCE(rp.max_overdue_days, 0) <= 180)
                    OR rp.total_overdue_amount / la.current_balance > 0.5
                THEN '可疑'
                ELSE '损失'
            END = '正常' THEN 0.01
            WHEN CASE 
                WHEN COALESCE(rp.overdue_count, 0) = 0 
                    AND COALESCE(rp.max_overdue_days, 0) = 0 
                    AND bs.risk_level IN ('低风险', '中风险')
                    AND la.current_balance / la.loan_amount <= 0.8
                THEN '正常'
                WHEN (COALESCE(rp.overdue_count, 0) <= 2 AND COALESCE(rp.max_overdue_days, 0) <= 30)
                    OR bs.risk_level = '高风险'
                    OR la.current_balance / la.loan_amount > 0.8
                THEN '关注'
                WHEN (COALESCE(rp.overdue_count, 0) > 2 AND COALESCE(rp.overdue_count, 0) <= 5)
                    OR (COALESCE(rp.max_overdue_days, 0) > 30 AND COALESCE(rp.max_overdue_days, 0) <= 90)
                    OR la.current_balance / la.loan_amount > 0.9
                THEN '次级'
                WHEN (COALESCE(rp.overdue_count, 0) > 5 AND COALESCE(rp.overdue_count, 0) <= 10)
                    OR (COALESCE(rp.max_overdue_days, 0) > 90 AND COALESCE(rp.max_overdue_days, 0) <= 180)
                    OR rp.total_overdue_amount / la.current_balance > 0.5
                THEN '可疑'
                ELSE '损失'
            END = '关注' THEN 0.05
            WHEN CASE 
                WHEN COALESCE(rp.overdue_count, 0) = 0 
                    AND COALESCE(rp.max_overdue_days, 0) = 0 
                    AND bs.risk_level IN ('低风险', '中风险')
                    AND la.current_balance / la.loan_amount <= 0.8
                THEN '正常'
                WHEN (COALESCE(rp.overdue_count, 0) <= 2 AND COALESCE(rp.max_overdue_days, 0) <= 30)
                    OR bs.risk_level = '高风险'
                    OR la.current_balance / la.loan_amount > 0.8
                THEN '关注'
                WHEN (COALESCE(rp.overdue_count, 0) > 2 AND COALESCE(rp.overdue_count, 0) <= 5)
                    OR (COALESCE(rp.max_overdue_days, 0) > 30 AND COALESCE(rp.max_overdue_days, 0) <= 90)
                    OR la.current_balance / la.loan_amount > 0.9
                THEN '次级'
                WHEN (COALESCE(rp.overdue_count, 0) > 5 AND COALESCE(rp.overdue_count, 0) <= 10)
                    OR (COALESCE(rp.max_overdue_days, 0) > 90 AND COALESCE(rp.max_overdue_days, 0) <= 180)
                    OR rp.total_overdue_amount / la.current_balance > 0.5
                THEN '可疑'
                ELSE '损失'
            END = '次级' THEN 0.25
            WHEN CASE 
                WHEN COALESCE(rp.overdue_count, 0) = 0 
                    AND COALESCE(rp.max_overdue_days, 0) = 0 
                    AND bs.risk_level IN ('低风险', '中风险')
                    AND la.current_balance / la.loan_amount <= 0.8
                THEN '正常'
                WHEN (COALESCE(rp.overdue_count, 0) <= 2 AND COALESCE(rp.max_overdue_days, 0) <= 30)
                    OR bs.risk_level = '高风险'
                    OR la.current_balance / la.loan_amount > 0.8
                THEN '关注'
                WHEN (COALESCE(rp.overdue_count, 0) > 2 AND COALESCE(rp.overdue_count, 0) <= 5)
                    OR (COALESCE(rp.max_overdue_days, 0) > 30 AND COALESCE(rp.max_overdue_days, 0) <= 90)
                    OR la.current_balance / la.loan_amount > 0.9
                THEN '次级'
                WHEN (COALESCE(rp.overdue_count, 0) > 5 AND COALESCE(rp.overdue_count, 0) <= 10)
                    OR (COALESCE(rp.max_overdue_days, 0) > 90 AND COALESCE(rp.max_overdue_days, 0) <= 180)
                    OR rp.total_overdue_amount / la.current_balance > 0.5
                THEN '可疑'
                ELSE '损失'
            END = '可疑' THEN 0.50
            ELSE 0.95
        END AS expected_loss_rate,
        
        -- 计算预期损失金额
        la.current_balance * 
        CASE 
            WHEN CASE 
                WHEN COALESCE(rp.overdue_count, 0) = 0 
                    AND COALESCE(rp.max_overdue_days, 0) = 0 
                    AND bs.risk_level IN ('低风险', '中风险')
                    AND la.current_balance / la.loan_amount <= 0.8
                THEN '正常'
                WHEN (COALESCE(rp.overdue_count, 0) <= 2 AND COALESCE(rp.max_overdue_days, 0) <= 30)
                    OR bs.risk_level = '高风险'
                    OR la.current_balance / la.loan_amount > 0.8
                THEN '关注'
                WHEN (COALESCE(rp.overdue_count, 0) > 2 AND COALESCE(rp.overdue_count, 0) <= 5)
                    OR (COALESCE(rp.max_overdue_days, 0) > 30 AND COALESCE(rp.max_overdue_days, 0) <= 90)
                    OR la.current_balance / la.loan_amount > 0.9
                THEN '次级'
                WHEN (COALESCE(rp.overdue_count, 0) > 5 AND COALESCE(rp.overdue_count, 0) <= 10)
                    OR (COALESCE(rp.max_overdue_days, 0) > 90 AND COALESCE(rp.max_overdue_days, 0) <= 180)
                    OR rp.total_overdue_amount / la.current_balance > 0.5
                THEN '可疑'
                ELSE '损失'
            END = '正常' THEN 0.01
            WHEN CASE 
                WHEN COALESCE(rp.overdue_count, 0) = 0 
                    AND COALESCE(rp.max_overdue_days, 0) = 0 
                    AND bs.risk_level IN ('低风险', '中风险')
                    AND la.current_balance / la.loan_amount <= 0.8
                THEN '正常'
                WHEN (COALESCE(rp.overdue_count, 0) <= 2 AND COALESCE(rp.max_overdue_days, 0) <= 30)
                    OR bs.risk_level = '高风险'
                    OR la.current_balance / la.loan_amount > 0.8
                THEN '关注'
                WHEN (COALESCE(rp.overdue_count, 0) > 2 AND COALESCE(rp.overdue_count, 0) <= 5)
                    OR (COALESCE(rp.max_overdue_days, 0) > 30 AND COALESCE(rp.max_overdue_days, 0) <= 90)
                    OR la.current_balance / la.loan_amount > 0.9
                THEN '次级'
                WHEN (COALESCE(rp.overdue_count, 0) > 5 AND COALESCE(rp.overdue_count, 0) <= 10)
                    OR (COALESCE(rp.max_overdue_days, 0) > 90 AND COALESCE(rp.max_overdue_days, 0) <= 180)
                    OR rp.total_overdue_amount / la.current_balance > 0.5
                THEN '可疑'
                ELSE '损失'
            END = '关注' THEN 0.05
            WHEN CASE 
                WHEN COALESCE(rp.overdue_count, 0) = 0 
                    AND COALESCE(rp.max_overdue_days, 0) = 0 
                    AND bs.risk_level IN ('低风险', '中风险')
                    AND la.current_balance / la.loan_amount <= 0.8
                THEN '正常'
                WHEN (COALESCE(rp.overdue_count, 0) <= 2 AND COALESCE(rp.max_overdue_days, 0) <= 30)
                    OR bs.risk_level = '高风险'
                    OR la.current_balance / la.loan_amount > 0.8
                THEN '关注'
                WHEN (COALESCE(rp.overdue_count, 0) > 2 AND COALESCE(rp.overdue_count, 0) <= 5)
                    OR (COALESCE(rp.max_overdue_days, 0) > 30 AND COALESCE(rp.max_overdue_days, 0) <= 90)
                    OR la.current_balance / la.loan_amount > 0.9
                THEN '次级'
                WHEN (COALESCE(rp.overdue_count, 0) > 5 AND COALESCE(rp.overdue_count, 0) <= 10)
                    OR (COALESCE(rp.max_overdue_days, 0) > 90 AND COALESCE(rp.max_overdue_days, 0) <= 180)
                    OR rp.total_overdue_amount / la.current_balance > 0.5
                THEN '可疑'
                ELSE '损失'
            END = '次级' THEN 0.25
            WHEN CASE 
                WHEN COALESCE(rp.overdue_count, 0) = 0 
                    AND COALESCE(rp.max_overdue_days, 0) = 0 
                    AND bs.risk_level IN ('低风险', '中风险')
                    AND la.current_balance / la.loan_amount <= 0.8
                THEN '正常'
                WHEN (COALESCE(rp.overdue_count, 0) <= 2 AND COALESCE(rp.max_overdue_days, 0) <= 30)
                    OR bs.risk_level = '高风险'
                    OR la.current_balance / la.loan_amount > 0.8
                THEN '关注'
                WHEN (COALESCE(rp.overdue_count, 0) > 2 AND COALESCE(rp.overdue_count, 0) <= 5)
                    OR (COALESCE(rp.max_overdue_days, 0) > 30 AND COALESCE(rp.max_overdue_days, 0) <= 90)
                    OR la.current_balance / la.loan_amount > 0.9
                THEN '次级'
                WHEN (COALESCE(rp.overdue_count, 0) > 5 AND COALESCE(rp.overdue_count, 0) <= 10)
                    OR (COALESCE(rp.max_overdue_days, 0) > 90 AND COALESCE(rp.max_overdue_days, 0) <= 180)
                    OR rp.total_overdue_amount / la.current_balance > 0.5
                THEN '可疑'
                ELSE '损失'
            END = '可疑' THEN 0.50
            ELSE 0.95
        END AS expected_loss_amount
    FROM ods_loan_account la
    LEFT JOIN tmp_repayment_features rp ON la.cust_id = rp.cust_id
    LEFT JOIN tmp_behavior_score bs ON la.cust_id = bs.cust_id
    WHERE la.loan_status <> 'closed'
      AND la.disbursement_date <= p_cutoff_date;
    
    GET DIAGNOSTICS v_record_count = ROW_COUNT;
    RAISE INFO '步骤6完成，生成 % 条贷款分类记录', v_record_count;
    
    -- ============== 步骤7: 结果写入目标表 ==============
    RAISE INFO '步骤7: 结果写入目标表';
    BEGIN
        -- 清空目标表中当前批次的数据
        DELETE FROM dwd_credit_risk_evaluation
        WHERE batch_id = p_batch_id;
        
        -- 插入新数据
        INSERT INTO dwd_credit_risk_evaluation (
            batch_id,
            calc_date,
            cust_id,
            gender,
            age,
            age_group,
            education_level,
            income_level,
            occupation,
            credit_card_count,
            loan_count,
            total_applications,
            approved_count,
            rejected_count,
            total_loan_amount,
            avg_loan_amount,
            max_loan_amount,
            min_approval_hours,
            max_approval_hours,
            avg_approval_hours,
            business_loan_count,
            consumption_loan_count,
            mortgage_loan_count,
            total_repayments,
            total_repayment_amount,
            total_due_amount,
            overdue_count,
            serious_overdue_count,
            max_overdue_days,
            avg_overdue_days,
            bad_debt_count,
            total_overdue_amount,
            overdue_rate,
            bad_debt_rate,
            credit_score,
            credit_history_length,
            public_record_count,
            query_count_3m,
            query_count_6m,
            query_count_12m,
            outstanding_loans,
            total_outstanding_amount,
            max_delinquency,
            credit_grade,
            age_score,
            income_score,
            education_score,
            application_frequency_score,
            approval_rate_score,
            overdue_score,
            max_overdue_days_score,
            credit_bureau_score,
            total_score,
            risk_level,
            loan_id,
            loan_amount,
            loan_term,
            loan_type,
            disbursement_date,
            maturity_date,
            current_balance,
            loan_classification,
            expected_loss_rate,
            expected_loss_amount,
            create_time
        )
        SELECT 
            p_batch_id,
            p_cutoff_date,
            cb.cust_id,
            cb.gender,
            cb.age,
            cb.age_group,
            cb.education_level,
            cb.income_level,
            cb.occupation,
            cb.credit_card_count,
            cb.loan_count,
            la.total_applications,
            la.approved_count,
            la.rejected_count,
            la.total_loan_amount,
            la.avg_loan_amount,
            la.max_loan_amount,
            la.min_approval_hours,
            la.max_approval_hours,
            la.avg_approval_hours,
            la.business_loan_count,
            la.consumption_loan_count,
            la.mortgage_loan_count,
            rp.total_repayments,
            rp.total_repayment_amount,
            rp.total_due_amount,
            rp.overdue_count,
            rp.serious_overdue_count,
            rp.max_overdue_days,
            rp.avg_overdue_days,
            rp.bad_debt_count,
            rp.total_overdue_amount,
            rp.overdue_rate,
            rp.bad_debt_rate,
            cr.credit_score,
            cr.credit_history_length,
            cr.public_record_count,
            cr.query_count_3m,
            cr.query_count_6m,
            cr.query_count_12m,
            cr.outstanding_loans,
            cr.total_outstanding_amount,
            cr.max_delinquency,
            cr.credit_grade,
            bs.age_score,
            bs.income_score,
            bs.education_score,
            bs.application_frequency_score,
            bs.approval_rate_score,
            bs.overdue_score,
            bs.max_overdue_days_score,
            bs.credit_bureau_score,
            bs.total_score,
            bs.risk_level,
            lc.loan_id,
            lc.loan_amount,
            lc.loan_term,
            lc.loan_type,
            lc.disbursement_date,
            lc.maturity_date,
            lc.current_balance,
            lc.loan_classification,
            lc.expected_loss_rate,
            lc.expected_loss_amount,
            CURRENT_TIMESTAMP
        FROM tmp_customer_base cb
        LEFT JOIN tmp_loan_app_features la ON cb.cust_id = la.cust_id
        LEFT JOIN tmp_repayment_features rp ON cb.cust_id = rp.cust_id
        LEFT JOIN tmp_credit_bureau cr ON cb.cust_id = cr.cust_id
        LEFT JOIN tmp_behavior_score bs ON cb.cust_id = bs.cust_id
        LEFT JOIN tmp_loan_classification lc ON cb.cust_id = lc.cust_id;
        
        GET DIAGNOSTICS v_record_count = ROW_COUNT;
        RAISE INFO '步骤7完成，写入 % 条评估记录', v_record_count;
    EXCEPTION
        WHEN OTHERS THEN
            v_error_msg := SQLERRM;
            RAISE EXCEPTION '数据写入失败: %', v_error_msg;
    END;
    
    v_end_time := CURRENT_TIMESTAMP;
    RAISE INFO '批次 % 信贷风险评估完成，总耗时: %', p_batch_id, v_end_time - v_start_time;
    
    -- 提交所有操作
    COMMIT;
EXCEPTION
    WHEN OTHERS THEN
        v_error_msg := SQLERRM;
        RAISE EXCEPTION '信贷风险评估过程中发生错误: %', v_error_msg;
        -- 回滚所有操作
        ROLLBACK;
END;
;


--加工逻辑

加工逻辑复杂度分析
1.多表关联：涉及 5 张原始表的关联和聚合
2.评分模型：包含 8 个维度的评分规则和权重计算
3.五级分类算法：基于多个条件的复杂逻辑判断
4.时间窗口计算：使用截止日期过滤数据
5.异常处理：存储过程包含完整的事务控制和错误处理
6.性能优化：使用临时表减少重复计算，避免全量扫描

分步功能说明
1. 准备客户基础信息
使用表：ods_customer_info（原始客户信息表）
字段：cust_id、gender、age、education_level、income_level、occupation 等
加工逻辑：
过滤无效客户（is_valid = 1）
按年龄分组（如 "25-34"）
手机号标准化（去除非数字字符）
2. 计算贷款申请特征
使用表：ods_loan_application（贷款申请表）
字段：app_id、app_status、loan_amount、loan_purpose、apply_time、approve_time
加工逻辑：
统计总申请次数、审批通过 / 拒绝次数
计算申请金额的总和、平均值、最大值
计算审批时长（小时）的最小、最大、平均值
按贷款用途分类统计（经营、消费、房贷）
3. 计算还款行为特征
使用表：ods_repayment_record（还款记录表）
字段：repayment_id、is_overdue、overdue_days、is_bad_debt、due_amount、repayment_amount
加工逻辑：
统计还款次数、总还款金额、逾期次数、严重逾期次数
计算最大逾期天数、平均逾期天数（仅计算逾期记录）
计算逾期率和不良率（逾期金额 / 应还金额）
4. 整合外部征信数据
使用表：ext_credit_bureau（外部征信表）
字段：credit_score、credit_history_length、query_count_3m、outstanding_loans 等
加工逻辑：
为每个客户关联最近的征信报告
将征信分数转换为信用等级（A+~D）
5. 计算行为评分卡
使用表：所有临时表（客户、申请、还款、征信）
加工逻辑：
设计多维度评分规则（年龄、收入、教育、申请频率、还款记录、征信）
每个维度分配权重，计算总分（最高 150 分）
根据总分划分风险等级（低、中、高）
6. 贷款五级分类
使用表：ods_loan_account（贷款账户表）、所有临时表
字段：loan_id、loan_amount、current_balance、disbursement_date 等
加工逻辑：
基于还款记录、风险等级、余额比例等因素
实现五级分类（正常、关注、次级、可疑、损失）
计算预期损失率和预期损失金额
7. 结果写入目标表
目标表：dwd_credit_risk_evaluation（信贷风险评估宽表）
加工逻辑：
整合所有维度的信息到一张宽表
支持后续报表、BI 分析、风险预警等应用

表名	                      类型	           说明
ods_customer_info	        原始表	            客户基本信息
ods_loan_application	    原始表	            贷款申请记录
ods_repayment_record	    原始表	            还款记录
ext_credit_bureau	        外部数据源	       征信局数据
ods_loan_account	        原始表	            贷款账户信息
dwd_credit_risk_evaluation	目标表（DWD 层）	  信贷风险评估结果宽表
```

# 四、MySQL

## 1.MySQL 中 InnoDB 和 MyISAM 存储引擎的核心区别 

### **一、基础特性对比**

| **特性**         | **InnoDB**                   | **MyISAM**                     |
| ---------------- | ---------------------------- | ------------------------------ |
| **事务支持**     | 支持（ACID 特性）            | 不支持                         |
| **外键约束**     | 支持                         | 不支持                         |
| **锁机制**       | 行级锁（并发性能更好）       | 表级锁（并发性能较差）         |
| **崩溃恢复能力** | 支持（通过 redo/undo 日志）  | 不支持（需手动修复）           |
| **聚簇索引**     | 支持（数据存储在主键索引中） | 不支持（数据和索引分开存储）   |
| **全文索引**     | 5.6 + 版本支持               | 原生支持，性能更好             |
| **空间利用率**   | 较高（聚簇索引节省空间）     | 较低（非聚簇索引占用更多空间） |

### **二、性能对比**

| **场景**         | **InnoDB**                           | **MyISAM**                     |
| ---------------- | ------------------------------------ | ------------------------------ |
| **读密集型操作** | 中等（行级锁减少冲突，但有事务开销） | 高（表级锁在读时可并发）       |
| **写密集型操作** | 高（行级锁只锁定单行）               | 低（表级锁导致写操作串行）     |
| **大数据量查询** | 高（聚簇索引减少 IO）                | 中等（非聚簇索引需两次 IO）    |
| **排序操作**     | 中等（需回表获取数据）               | 高（索引和数据分离，排序更快） |

### **三、存储结构对比**

| **特性**         | **InnoDB**                            | **MyISAM**                                     |
| ---------------- | ------------------------------------- | ---------------------------------------------- |
| **文件结构**     | `.frm`（表结构） `.ibd`（数据和索引） | `.frm`（表结构） `.MYD`（数据） `.MYI`（索引） |
| **索引组织方式** | 聚簇索引（数据存储在主键 B + 树中）   | 非聚簇索引（索引和数据分开存储）               |
| **主键约束**     | 必须有主键（无显式定义时自动生成）    | 可选                                           |

### **四、适用场景对比**

| **场景**            | **InnoDB**                    | **MyISAM**                      |
| ------------------- | ----------------------------- | ------------------------------- |
| **事务性应用**      | ✅（如金融、电商交易）         | ❌                               |
| **高并发读写**      | ✅（行级锁支持并发）           | ❌（表级锁导致阻塞）             |
| **外键关联**        | ✅（强制引用完整性）           | ❌                               |
| **全文检索**        | ❌（5.6 + 版本支持但性能一般） | ✅（原生支持且性能优）           |
| **只读 / 静态数据** | ❌（事务开销）                 | ✅（无事务开销，查询缓存效率高） |
| **空间敏感场景**    | ✅（聚簇索引节省空间）         | ❌（非聚簇索引占用更多空间）     |

### **五、其他特性对比**

| **特性**     | **InnoDB**                               | **MyISAM**                   |
| ------------ | ---------------------------------------- | ---------------------------- |
| **统计信息** | 采样统计（可能不准确）                   | 精确统计（全量扫描）         |
| **备份方式** | 支持热备份（如 MySQL Enterprise Backup） | 需锁表备份                   |
| **自增列**   | 支持`AUTO_INCREMENT`（线程安全）         | 支持，但非事务安全           |
| **压缩表**   | 支持（通过`ROW_FORMAT=COMPRESSED`）      | 支持（通过`myisampack`工具） |

### **六、选择建议**

1. **优先选择 InnoDB**：
   - 需要事务支持（如转账、订单系统）。
   - 高并发场景（如 Web 应用、API 服务）。
   - 存在外键关联（如主从表结构）。
   - 数据一致性要求高（如金融、医疗系统）。
2. **优先选择 MyISAM**：
   - 只读或极少写操作（如配置表、字典表）。
   - 需要高效全文检索（如搜索引擎、论坛内容搜索）。
   - 空间有限且不需要事务（如嵌入式系统）。

 

MySQL 5.5+ 版本默认使用 InnoDB，MyISAM 主要用于兼容旧应用或特定场景。

## 2.Oracle和MySQL中的开窗函数的区别

### **一、基础语法对比**

| **特性**         | **Oracle**                                             | **MySQL**                            |
| ---------------- | ------------------------------------------------------ | ------------------------------------ |
| **函数调用语法** | 标准 `function() OVER (PARTITION BY ... ORDER BY ...)` | 同 Oracle（8.0 + 版本支持）          |
| **别名强制要求** | 必须为开窗函数结果指定别名                             | 可选（建议使用以提高可读性）         |
| **版本支持**     | 自 Oracle 8i 开始支持，成熟稳定                        | 8.0 + 版本支持，5.7 及以下需手动模拟 |

### **二、函数支持对比**

| **函数类型**             | **Oracle**                                                   | **MySQL**                                                    |
| ------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ |
| **专用窗口函数**         | 丰富（`ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`, `LAG()`, `LEAD()`, `FIRST_VALUE()`, `LAST_VALUE()`, `NTH_VALUE()`等） | 逐步完善（支持常见函数如`ROW_NUMBER()`, `RANK()`，但部分函数（如`NTH_VALUE()`）需自定义） |
| **聚合函数作为窗口函数** | 支持所有标准聚合（`SUM`, `AVG`, `MIN`, `MAX`, `COUNT`等）    | 支持所有标准聚合                                             |
| **分析函数**             | 支持复杂分析（如`CUME_DIST()`, `PERCENT_RANK()`）            | 支持部分分析函数（如`CUME_DIST()`）                          |

### **三、排序与分区对比**

| **特性**                     | **Oracle**                                  | **MySQL**                                                    |
| ---------------------------- | ------------------------------------------- | ------------------------------------------------------------ |
| **ORDER BY 影响**            | 决定窗口函数的计算顺序（如累计求和）        | 同 Oracle                                                    |
| **窗口框架（Window Frame）** | 支持灵活定义（`ROWS/RANGE BETWEEN`）        | 支持基本框架（`ROWS/RANGE BETWEEN`），但部分高级选项（如`GROUPS`）不支持 |
| **空值排序规则**             | 默认`NULLS LAST`（可通过`NULLS FIRST`调整） | 默认`NULLS LAST`（可通过`NULLS FIRST`调整）                  |

### **四、性能与优化对比**

| **特性**         | **Oracle**                 | **MySQL**                                      |
| ---------------- | -------------------------- | ---------------------------------------------- |
| **大数据集处理** | 优化较好，支持并行计算     | 依赖版本和索引，复杂查询可能需手动调整执行计划 |
| **查询缓存**     | 支持，但效果取决于数据分布 | 支持，但 5.7 及以下版本对窗口函数支持有限      |
| **索引利用**     | 可利用索引优化窗口操作     | 同 Oracle                                      |

### **五、典型应用对比**

| **场景**         | **Oracle**                               | **MySQL**                |
| ---------------- | ---------------------------------------- | ------------------------ |
| **排名功能**     | `RANK()`, `DENSE_RANK()`, `ROW_NUMBER()` | 同 Oracle                |
| **分组统计**     | `SUM() OVER (PARTITION BY ...)`          | 同 Oracle                |
| **时间序列分析** | `LAG()`, `LEAD()`                        | 同 Oracle                |
| **复杂分析**     | `NTH_VALUE()`, `FIRST_VALUE()`           | 需自定义函数或子查询模拟 |

### **六、选择建议**

1. **优先使用 Oracle 开窗函数**：
   - 需要复杂分析函数（如`NTH_VALUE()`）。
   - 处理 TB 级大数据集。
   - 依赖 Oracle 生态（如 PL/SQL 集成）。
2. **优先使用 MySQL 开窗函数**：
   - 仅需基础窗口功能（如排名、分组统计）。
   - 项目已基于 MySQL 8.0+。
   - 需要与 Python/Pandas 等工具无缝集成。

 

对于 MySQL 5.7 及以下版本，建议使用子查询或用户变量模拟开窗函数，但性能和可读性较差。

# 五、Hadoop相关

 ### 1.HDFS

```
  HDFS主要是用于海量数据的存储
  主要组件分为Namenode，DataNode，SecondaryNameNode
  Namenode：是HDFS的唯一入口，主要负责存储和管理元数据
  DataNode：主要负责具体的文件块的存储
  SecondaryNameNode:主要负责辅助NameNode进行元数据的合并
  
  元数据：描述数据的数据，比如对于一张表来说，表中的具体的数据就是数据，但是表名，表中的字段名，表中字段的额数据类型等等就是元数据  
```

   ####  1.1 HDFS合并小文件

```sql
HDFS为什么不擅长处理小文件？
每个小文件都有对应的元数据，如果小文件多了，就会耗费namenode大量内存空间，对namenode造成负担

#语法
hadoop archive -archiveName 归档后的名字.har -p 小文件的共同父目录 小文件名 1 小文件名 2 小
文件名 3 文件在 HDFS 中的归档路径
#注意事项
-acrhiveName 后面填写归档后的目录名，目录名的结尾必须使用.har
-p 后面填写小文件的共同父目录，如果不适用-p ，那么小文件都必须使用绝对路径填写它们的位置
文件在 HDFS 中的归档路径，要求必须写当前 HDFS 中不存在的路径，如果存在，那么就会报错
hadoop archive -archiveName 456.har -p /user/yzdyk/smallfile 111.txt 222.txt 333.txt
/user/yzdyk/outputfile
hadoop archive -archiveName 678.har -p /user/yzdyk/smallfile 111.txt 222.txt 333.txt
/user/yzdyk/outputfile


解档小文件：
解档的思路就是将 har 中保存的小文件复制一份到 HDFS 中

hdfs dfs -mkdir /user/yzdyk/smallfile1
#适用于复制的内容不多的场景
hdfs dfs -cp har:///user/yzdyk/outputfile/678.har/* /user/yzdyk/smallfile1
#适用于内容比较多的场景 使用 hadoop distcp 指令完成，其底层使用的是 MapReduce 操作
hdfs dfs -mkdir /user/yzdyk/smallfile2
hadoop distcp har:///user/yzdyk/outputfile/678.har/* /user/yzdyk/smallfile2

```

#### 1.2 HDFS的读写流程

#####  1.2.1 读流程

```sql
读流程：就是将HDFS文件系统的额内容读取出来，对用-get操作，主要步骤分为一下几个阶段：
  
    1.客户端请求:客户端向namenode发送文件读取请求,请求中包含要读取的文件路径
    2.namenode进行响应:接收到请求后,检查文件的元数据信息,包括文件的块位置信息和副本信息,并将这些信息返回给客户端
    3.客户端与datenode进行通信:客户端根据namenode返回的块位置信息,直接与响应的datanode进行连接(通过网络拓扑结构),请求读取数据块
    4.datenode传输数据:datandoe接收到客户端的请求后,从本地磁盘读取相应事务数据块,并将数据传输给客户端
    5.数据合并:客户端接收到多个datanode传输的数据块后,将这些数据块合并成完整的文件
```

##### 1.2.2 写流程

```sql
HDFS的写流程：
   写流程：就是将Linux文件系统中的内容写入到HDFS文件系统中，对用-put操作，主要步骤分为以下几个阶段：
    1.客户端请求:客户端向namenode发送文件的写入请求,请求中包含写入文件路径和大小等信息
    2.namenode检查:namenode接收到请求后,检查文件系统的命名空间,确保文件路径不存在冲突.并为文件分配新的文件块
    3.namenode返回信息:namenode将文件块的位置信息(datanode的地址)返回给客户端
    4.客户端与datanode建立连接(管道连接):客户端根据namenode返回的信息,与第一个datanode建立连接,并且将数据块写入到该datanode上
    5.数据复制:第一个datandoe接收到数据块后复制到其他副本datanode上,形成多个副本
    6.确认响应:当所有的副本datanode都成功接收到数据块后,它们会给第一个datenode发送响应信息,第一个datanode再将确认信息返回给客户端
    7.客户端继续写入:客户端接收到确认信息后,继续向namenode请求分配下一个文件块,并重复上述步骤,直到所有的文件写入完成
    8.namenode更新元数据:当文件写入完成之后,namenode更新文件系统的元数据信息,记录文件的块位置和副本信息
```

#### 1.3为什么读流程需要使用网络拓扑结构，写流程需要使用管道连接

```sql
一、读流程使用网络拓扑结构的核心原因
1. 数据局部性与低延迟访问
HDFS 的设计假设是一次写入、多次读取，且数据读取以顺序访问为主（如 MapReduce 任务处理大文件）。网络拓扑结构的核心作用是通过机架感知策略，将数据副本分布在物理位置上最优的节点，从而最小化客户端与数据之间的网络延迟。具体机制包括：

节点距离计算：将集群网络抽象为树状结构，通过计算两个节点到达最近共同祖先的路径长度（如机架、交换机层级）来衡量距离。例如，同一机架内节点距离为 2，跨机架但同数据中心为 4，跨数据中心为 6。
优先选择最近副本：客户端请求读取数据时，NameNode 会根据网络拓扑排序副本位置，优先返回同机架或本地节点的 DataNode 地址。若客户端与 DataNode 在同一节点（如短路读取场景），则通过 Unix Domain Socket 直接访问本地磁盘，完全跳过网络传输，进一步提升性能。
并行读取优化：对于同一文件的多个数据块（Block），客户端会并行向不同 DataNode 发起请求，每个 Block 选择最近的副本。这种机制利用网络拓扑的局部性，最大化集群带宽利用率。
2. 容错与数据冗余的权衡
网络拓扑结构还影响数据副本的分布策略。例如，默认三副本策略下：

第一副本：优先存放在客户端所在节点（若客户端在集群内），否则随机选择集群内节点。
第二副本：存放在不同机架的随机节点，确保机架级容错。
第三副本：存放在第二副本所在机架的另一节点，减少跨机架写入但保证数据冗余。

这种分布策略在可靠性（避免单机架故障导致数据丢失）和读取性能（减少跨机架数据传输）之间取得平衡。客户端读取时，即使某个节点故障，也能快速切换到同机架或跨机架的其他副本，而无需全局扫描所有节点。
3. 集群资源的全局优化
NameNode 通过心跳机制收集所有 DataNode 的拓扑信息和负载状态，在分配读取请求时会综合考虑：

节点负载：跳过繁忙节点，选择负载较低的 DataNode。
网络带宽：优先使用同一机架内的高带宽链路，避免跨机架链路成为瓶颈。
二、写流程使用管道连接的核心原因
1. 流水线传输提升写入吞吐量
写入流程的核心挑战是将大规模数据高效分发到多个副本节点。管道机制通过流式传输和并行处理解决这一问题：

数据分块与分包：文件被切分为 128MB 的 Block（默认），每个 Block 进一步拆分为 64KB 的 Packet（包含 512B 数据和 4B 校验码）。
管道建立：客户端向 NameNode 请求分配 3 个 DataNode（dn1、dn2、dn3），并按顺序建立 TCP 连接，形成传输管道。
流水线传输：客户端将 Packet 发送给 dn1，dn1 在本地存储数据的同时将 Packet 转发给 dn2，dn2 同样操作后转发给 dn3。这种 “边接收边转发” 的模式充分利用每个节点的带宽，避免传统 “逐个写入” 的串行瓶颈。
2. 反向 ACK 确认机制保证数据完整性
管道机制通过链式 ACK 确认确保所有副本写入成功：

ACK 队列管理：客户端维护一个 ACK 队列，每个 Packet 发送后等待确认。dn3 收到 Packet 后，向 dn2 发送 ACK；dn2 收到后向 dn1 发送 ACK；最终 dn1 将确认信息返回客户端。
故障处理：若某个 DataNode 在传输中失败（如宕机或网络中断），管道会动态重组，跳过故障节点，并由 NameNode 触发副本复制以恢复冗余。
3. 减少 NameNode 交互与网络开销
管道机制通过以下设计降低集群控制面负载：

单次元数据交互：NameNode 仅在写入开始时分配 DataNode 列表，后续数据传输完全由客户端与 DataNode 直接交互，无需频繁访问 NameNode。
跨机架写入优化：根据机架感知策略，第二副本跨机架存储，但第三副本同机架存储。这种策略减少跨机架写入次数（仅一次），而读取时仍可利用跨机架的冗余副本，平衡了写入性能与可靠性。
4. 支持大规模并发写入
管道机制通过数据包批处理和异步传输支持高并发场景：

批量发送：客户端可将多个 Packet 批量发送到管道，无需等待每个 ACK 返回，提升传输效率。
流量控制：DataNode 通过窗口机制控制接收速率，避免缓冲区溢出或网络拥塞。
```



### 2.MapReduce的详细流程

```sql

1. 数据读取阶段：InputSplit & RecordReader
   InputSplit：
   Hadoop 将 HDFS 上的输入文件分割为逻辑片段（InputSplit），每个 Split 一般对应一个 Mapper 任务，但    不直接对应 HDFS 的物理块。
   
   RecordReader：
   
   从每个 InputSplit 中读取一条一条的数据记录（如一行），解析成 <key, value> 对（如 <offset,    line>），传递给 Mapper。
   
2.Map 阶段：逻辑处理（select / where / join）
   Mapper 执行：
   对输入的每条<k1,v1>执行业务逻辑处理，例如：
   过滤（如where逻辑）
   投影（如select某些字段）
   解析字段、构建中间key
   映射生成新的<k2,v2> (通常k2是join key或group by key)
3.缓存 & 溢写（Spill to Disk）
   Map Output 缓存：
   所有 <k2, v2> 结果先写入内存缓冲区，默认大小 100MB 左右。
   溢写触发：
   缓冲区使用率达到阈值（默认 80%）时触发溢写（spill）：
     1.将内存中的 kv 对按 key 排序
     2.分区（partition）写入多个文件（一个 Reducer 对应一个 partition）
     3.本地磁盘上形成多个临时溢写文件
4. Spill 文件合并（Merge Phase）
   合并过程：
   Map Task 完成后，会将多个 spill 文件进行多路归并排序，合成最终的 map output 文件。
   压缩：
   通常启用中间结果压缩（如 Snappy），减小网络传输成本。
5.Shuffle 阶段：分发中间结果
   Partition：
   每个 <k2, v2> 根据 partitioner（通常是 key.hashCode() % numReducers）确定属于哪个 Reducer。
   Pull 拉取数据：
   Reducer 从各个 Mapper 节点拉取属于自己的分区数据。这个过程称为 **Shuffle**，是网络密集型阶段。
6. Sort & Group 阶段（Reducer端）
   全局排序：
   Reducer 会对拉取到的所有 <k2, v2> 对进行按 key 全排序。
   Group By：
   将相同的 key 分组传入 reduce(key, [values])。
7. Reduce 阶段：聚合逻辑处理
   Reducer 对每个 key 执行业务逻辑（如 sum、count、join 聚合等），输出 <k3, v3>。
8. 输出阶段：写入 HDFS
   OutputFormat：
   Reducer 的输出最终写入 HDFS，每个 Reducer 生成一个结果文件。
   可以支持不同的格式（如 TextOutputFormat、SequenceFile 等）
   
## 小结图示（文字版）：
   InputSplit -> RecordReader -> Mapper -> (Partition + Sort + Spill) -> Merge
 -> Shuffle -> Sort + Group -> Reducer -> HDFS Output
 
 这个流程在 Spark Shuffle 或 Hive MapJoin/SortMergeJoin 机制中也有类似表现。如果你希望我画出流程图或举个具体 SQL + MapReduce 的例子，我也可以继续补充。是否需要？
 
 具体场景：
 统计一张表中每个年龄的人数？
 假设一张用户表，有id，name，age字段
 id name age
 1  张三  20
 2  李四  21
 3  王五  18
 4  赵六  21
 
 split阶段：
 1.按照256M一片的大小（默认是128M，可以进行调整），进行切片，切片的数量决定了MapTask的数量
 
 
 Map函数计算过程：
 1.会对切片中的内容转换成key-value的形式，通常转换成<偏移量 一行内容>
 例如：
 <0，"1  张三  20">
 <1,"2  李四  21">
 <2,"3  王五  18">
 <3,"4  赵六  21">
 内容计算出来之后，统一每一个年龄的人数<20,1>,<21,1>,<18,1>,<21,1>
 
2.Map计算的结果不会直接写入硬盘中，会在内存中开辟一个环形缓冲区，用于临时存储数据。
    这个环形缓冲区的大小默认是100M，当达到环形缓冲器的80%时，也是80M的时候，会溢写（spill）到硬盘中，会生成一个临时性的文件来存储这个数据。

3.数据在缓冲区是按照分区存储。根据hash（） mod（分区数），在分区内会进行一次快速排序，使得每一个分区内的数据是有序的。后面还会进行一次归并排序，将同一个分区的数据，聚集到一起（此时每个分区中数据不是有序的，例如都是18 20 18 20 ）。

4.分区后的结果：
0分区：<20,1> <18,1>
1分区：<21,1> <21,1>

5.reducetask:
环形缓冲区中会主动下载Maptask中同一分区的数据。之后会溢出成多个临时文件。这些临时文件都是同一个分区的数据

6.将多个临时文件进行合并，合并成一个文件，并且对文件的内容进行一次排序，然后进入Reduce函数中进行汇总计算。

7.Reduce函数按照key分组计算，key如果相同，就会分为一组，统一进行计算

```

![1749698028872](C:\Users\HP\AppData\Roaming\Typora\typora-user-images\1749698028872.png)

### 3.Yarn

#### 3.1 Yarn的组件

```
Yarn主要包括：ResourceManager、NodeManager、ApplicationMaster
YARN 的核心组件通过分层设计实现了资源管理与计算框架的解耦：

ResourceManager负责全局资源调度，提供公平、高效的多租户资源分配。
NodeManager负责节点资源隔离和任务执行环境管理。
ApplicationMaster负责具体应用程序的资源协商和任务调度
Container：负责确保不同作业的 Container 互不干扰。

```

####  3.2 Yarn的调度流程

```
1.作业提交：客户端向 ResourceManager 提交应用程序，包括 ApplicationMaster 的启动命令、资源需求等信息。
2.AM 启动：ResourceManager 为应用程序分配第一个 Container，并在该 Container 中启动 ApplicationMaster。
3.资源协商：ApplicationMaster 向 ResourceManager 注册，并根据作业需求申请资源（如需要多少个 Map/Reduce 任务）。
4.任务执行：ApplicationMaster 与 NodeManager 通信，启动具体任务的 Container，并监控任务执行状态。
5.作业完成：ApplicationMaster 完成资源释放，并向 ResourceManager 注销自己。
```

#### 3.3 Yarn的调度算法

```
FIFO调度器(First In First Out):**单队列,根据提交作业的先后顺序,先来先服务

优点:先进先出

缺点:单队列，不支持多队列

容量调度器(Capacity Scheduler): 多队列,每一个队列优先采用FIFO的策略,也是工作中最常用的调度器,也是默认使用的调度器.,也是使用最多的调度器

特点:可以根据任务的优先级,优先执行某些任务,同时,每个队列的资源也是动态变化的,可以根据任务量大小,动态调整各个队列的资源大小

公平调度器(Fair  Scheduler):**也是多队列的调度器,也可以动态调整每个队列的资源,而且统一队列中的任务均分每个队列的资源.
```

# 六、银行业务

### 1.银行十大主题（宽表）模型概览：

1. 客户主题（Customer）
   - 客户基本信息、证件、联系信息、职业、收入等。
   - 企业客户和个人客户的区分。
2. 账户主题（Account）
   - 储蓄账户、贷款账户、信用卡账户等账户信息。
   - 包括开户时间、账户状态、余额等。
3. 交易主题（Transaction）
   - 所有客户交易流水，包含存取款、转账、支付等。
   - 关联账户、渠道、交易类型。
4. 产品主题（Product）
   - 银行产品信息：贷款、信用卡、理财、存款等。
   - 产品分类、利率、期限、风险等级等。
5. 渠道主题（Channel）
   - 银行服务渠道，如网点、自助设备、手机银行、网银、电话银行等。
   - 渠道使用情况分析、客户偏好等。
6. 贷款主题（Loan）
   - 贷款申请、放款、还款、利率、违约等。
   - 与客户、产品、账户相关联。
7. 信用卡主题（Credit Card）
   - 卡片信息、消费记录、账单、还款、额度使用等。
   - 与账户、客户、产品等关联。
8. 风险主题（Risk）
   - 信用风险、操作风险、市场风险等。
   - 风险评级、逾期记录、不良资产等。
9. 财务主题（Finance）
   - 资产负债表、利润表、财务报表相关数据。
   - 收入、支出、利息等。
10. 营销主题（Marketing）
    - 客户细分、活动响应、渠道营销、产品推荐等。
    - 客户画像、生命周期价值（CLV）分析。

### 2.贷前|贷中|贷后（你对信贷业务的了解）

#### 2.1贷前（风险预判 & 授信评估）

客户在提交贷款申请前的审批与评估环节

具体涉及到的内容：

- 客户准入判断（黑名单、行业限制）
- 资质评估（年龄、收入、职业、信用记录等）
- 风险评分模型（如信用评分卡）
- 授信额度计算
- 利率、产品匹配
- 抵押担保审核

这部分基本在信贷审批系统、反欺诈引擎、统一授信系统取数

#### 2.2贷中（合同签署 & 资金发放）

客户申请已通过，正在放款的过程，目标是“怎么放贷”

具体涉及到的内容：

- 合同签署与归档（电子签章、协议落地）
- 放款流程控制（打款账户校验、资金来源控制）
- 担保手续落实（抵押登记、保单录入）
- 放款核查（多级审批、风险复审）
- 贷后计划生成（还款计划、账务登记）

系统举例：核心信贷系统、放款调度系统、账务系统

#### 2.3贷后（还款 & 风险监控）

放款完成后到贷款结清/核销之间的全生命周期管理，目标是“是否按时还”

具体涉及到的内容：

- 还款跟踪（按期还款、提前结清、逾期记录）
- 利息计提与入账（对账与利润确认）
- 催收管理（智能催收、人工催收）
- 风险预警（风险客户识别、贷款分类变化）
- 不良核销 & 代偿处理
- 报表报送 & 监管检查

系统举例：贷后管理系统、催收系统、风险预警系统、报送系统

### 3.贷款五级分类：

银行贷款五级分类：①正常：借款人能正常还款，无逾期风险；②关注：存在潜在风险（如收入下降），但目前仍能还款，包括轻微逾期（如30天以内） M1；③次级：借款人还款能力出现明显问题，依靠正常收入无法足额还款，需处置资产，逾期时间在90-180天左右；④可疑：借款人无法足额还款，即使处置资产也可能损失，逾期时间在180-360天左右；⑤损失：采取所有措施后，本息仍无法收回或极少收回。逾期时间超过360天

逾期贷款：关注、次级、可疑、损失

不良贷款：次级、可疑、损失

正常 逾期 呆滞 呆账

# 七、数据治理

   ### 1.你们是怎么做数据治理的？

```

我们有专门的数据治理平台，里面会按业务主题划分具体的指标规范，比如某个某个指标属于某个指标大类的一级分类下的二级分类下的...的哪个具体的指标，还会包括这个指标对应的业务逻辑是什么，具体的取数口径是什么，取的数据是来源于哪个业务系统，最后的指标应用在哪个业务系统里。同时，还有专门的数据质量的一些可视化的界面，监控每天新增了哪些指标，数据质量的状态（比如缺失率，时效性，一致性等）。除此之外，我们还设立了一些权限等级，针对不同的业务部门开放查看不同的指标口径的权限：

主要工作包括这么几个部分：

1.确定数据治理平台的参与人

工作参与人员：
甲方有专门成立数据治理委员会，会发布一些他们内部的一些实施细则，主要人员包括甲方的科技部门和业务部门的领导，甲方的科技人员及业务人员，我们（乙方）这边的领导，项目经理，还有我们的几个开发人员，数据分析人员，大概十几人左右的团队。

2.构建数据标准与规范体系：

1. 数据模型与元数据管理
企业级数据模型：设计统一的数据结构（如实体 - 关系模型），消除数据孤岛。
元数据管理：建立元数据仓库，记录数据来源、定义、关系、变更历史，支持数据血缘分析。
2. 数据编码与命名规范
主数据标准：统一客户、产品、供应商等核心实体的编码规则（如客户 ID 格式：CUST+6 位数字）。
字段命名规范：定义字段命名规则（如使用英文全称，避免缩写歧义），确保跨系统一致性。
3. 数据质量标准
完整性：确保必填字段无缺失（如订单必须有客户 ID）。
准确性：数据符合业务规则（如年龄必须为正整数）。
一致性：跨系统数据一致（如同一客户在 CRM 和 ERP 中的信息匹配）。
及时性：数据更新满足时效要求（如交易数据实时同步）。


2.实施数据质量管控
1. 数据质量评估
规则定义：基于业务需求制定质量规则（如通过 SQL 脚本或工具配置规则）。
数据 profiling：分析数据分布、异常值、重复率，识别潜在问题。
评估报告：定期生成质量报告，可视化展示问题（如热力图、仪表盘）。
2. 数据清洗与修复
自动化清洗：通过 ETL 工具（如 Informatica、Talend）或 Python 脚本实现数据标准化、去重、补全。
人工干预：对复杂问题（如歧义数据）进行人工审核和修正。
3. 持续监控机制
实时监控：对关键数据（如交易数据）进行实时校验，异常时触发告警。
周期性检查：定期（如每日 / 每周）对全量数据进行质量扫描，跟踪改进效果。

3.推进数据安全与合规管理
1. 数据分类分级
敏感数据识别：标记高风险数据（如个人隐私、财务数据），实施差异化管控。
访问权限控制：基于角色的访问控制（RBAC），限制敏感数据的查看和操作权限。
2. 合规与隐私保护
法规遵从：确保数据处理符合 GDPR、HIPAA 等法规要求，如数据跨境传输审批、用户授权机制。
数据审计：记录数据访问日志，定期进行合规审计，防范数据泄露风险。
3. 数据生命周期管理
存储策略：根据数据价值和时效要求，选择存储介质（如热数据存 SSD，冷数据归档至磁带）。
数据销毁：建立过期数据清理机制，确保合规销毁（如敏感数据加密后删除）。

4.建设数据治理技术平台
1. 数据治理工具链
元数据管理工具：如 Collibra、Alteryx，实现元数据的集中管理和可视化。
数据质量工具：如 DataQualityPro、Ataccama，自动化质量规则配置和监控。
主数据管理（MDM）平台：如 SAP MDM、Informatica MDM，统一管理核心实体数据。
2. 数据集成与共享
数据湖 / 数据仓库：构建统一的数据存储，支持跨部门数据共享和分析。
API 网关：通过标准化接口（如 REST API）实现系统间数据交换，控制数据访问权限。
3. 自动化与 AI 赋能
机器学习：利用异常检测算法自动识别数据质量问题，减少人工干预。
自然语言处理（NLP）：自动分类文档数据，提取元数据，加速数据编目。
```

# 八.项目流程

```sql
（1）需求分析：
1、开发人员、业务人员、需求人员、项目负责人一起参与需求沟通会议，梳理文档落地
2、产品经理出具相关需求文档并告知项目负责人，项目负责人告知开发人员并转交文档
（2）数据接入：数据源 -- >  ODS
通过明确的需求文档或相关文档，对接数据源，使用Sqoop或DataX等数据同步工具进行数据接入。接入的数据可分为：增量、全量数据，也就是增量或全量抽取数据。
数据抽取至ODS层后，对数据进行校验。通常采用HiveSQL抽样稽查、Python脚本自动稽查、Shell脚本自动稽查。无误后继续开发。同时数据接入后通常采用日分区表进行存储。
（3）数据清洗：ODS -->  DWD（数据明细层）
1、通过HiveSQL或Kettle等形式对数据进行清洗，通常会对重复数据进行去重操作、缺失值进行填充（填充规则由开发文档规定）、校验异常数据进行修正（由开发文档规定）。
2、对数据进行事实与维度的区分：
事实通常为产生量化的数据（随时改变）；维度通常是公共属性的数据或码表（很少改变）
先设计DWD层的表结构，进行评审，通过后开始使用HiveSQL形式加载不同字段至不同表。
（4）建模或主题汇总：DWD  -->  DWS（明细数据汇总）
1、对于已完成的事实与维度表进行预聚合操作。先设计宽表模型，进行审核，通过后使用HiveSQL连接不同表，把N个字段加载至宽表中，形成该主题宽表。（宽表由业务决定），除此之外也会进行预聚合操作，例如：在银行信贷业务中，可以把逾期率或逾期人数等提前预聚合到该宽表中，从而更快提取所需计算的字段或指标。
（5）数据计算：DWS  -->  ADS（指标结果存储）
1、通过宽表的建立和完善，从而对于指标需求的开发可以更快提取进行计算。进行HiveSQL脚本的开发，完成该需求或指标，并加载至ADS表中。通常ADS表不会进行分区或别的任何操作，仅做存储结果使用。
（6）测试：
1、自测。
1）通过手工计算结果准确性对比SQL计算后结果进行准确性校验
2）使用历史数据进行数据回溯测试，与需求方预期结果是否相符
2、专门测试人员测试。完成开发后，进行提测，把该需求提到测试方进行测试
（7）审核：
1、当所有需求相关完成后，需准备相关过审文档，提交至甲方进行审核，通过后方可上线
（8）上线：
1、编写上线文档：把该需求所涉及的所有操作转换为一个可复刻操作的文档，并提交上线审批，通过后交由负责上线的人员进行上线，并待命等待上线完成。（通常是有专门上线人员或账号有权访问生产环境）
```

### 1.银行数仓搭建全流程

```
银行数仓搭建是一个系统性工程，需结合银行业务特性（如强合规性、高安全性、复杂业务逻辑）与数据架构规划，以下从需求分析到上线的全流程进行详细拆解：

一、需求分析与规划阶段
1. 业务需求调研
核心目标：明确数仓服务的业务场景（如风控分析、客户画像、监管报表、盈利分析等），例如：
风控场景：需整合借贷记录、征信数据、交易流水以构建风险评分模型；
监管场景：满足央行、银保监会的合规报表（如资本充足率、流动性指标）报送需求。
用户角色划分：区分业务部门（如零售银行、公司金融）、技术部门、管理层的不同需求，例如管理层更关注实时经营看板，业务部门关注细分客群分析。
指标体系梳理：建立统一的指标字典，明确口径（如 “日均存款” 定义为月内每日存款余额的算术平均），避免数据歧义。

2. 技术可行性评估
数据规模预测：估算历史数据量（如核心交易数据每日增量 TB 级）、未来 3-5 年增长预期，确定存储架构（分布式存储如 HDFS 或集中式存储如 Oracle Exadata）。
性能要求：定义查询响应时间（如即席查询≤5 秒，批量报表≤30 分钟）、并发量（如支持 500 + 用户同时访问）。
合规与安全要求：落实数据脱敏（如客户身份证号脱敏为 “*1234”）、权限管控

二、数仓建模阶段
1. 概念模型设计
主题域划分：按银行业务领域划分核心主题（通常包括客户、账户、交易、产品、机构、风控等），例如：
客户主题：整合客户基本信息、身份信息、联系方式等；
交易主题：涵盖存取款、转账、支付等各类交易记录。
ER 图设计：定义主题域间的关系（如客户与账户的一对多关系），确保业务完整性。

2. 逻辑模型设计
维度建模：采用星型或雪花模型，定义维度表（如时间维度、地域维度）和事实表（如交易事实表）
（详细讲讲雪花模型和星座模型的区别：
雪花模型
结构设计：以星型模型为基础，将维度表进一步规范化（拆分维度表为更小的子表），形成类似 “雪花” 的层级结构。
例如：客户维度表可拆分为 “客户基本信息表”“客户地址表”“客户联系方式表” 等，通过外键关联。
核心特征：
维度表呈层级化拆分，减少数据冗余。
表数量较多，关系复杂。

星座模型
结构设计：包含多个事实表，共享部分维度表，形成类似 “星座” 的多星型结构。
示例：银行数据仓库中，“交易事实表” 和 “客户行为事实表” 可共享 “客户维度表”“时间维度表”。
核心特征：
多事实表协同工作，支持多业务场景分析。
维度表被多个事实表复用，降低建模成本。
）
维度表：存储描述性信息（如时间维度包含年、季、月、日字段）；
事实表：存储量化数据（如交易金额、交易笔数），关联维度表主键。
粒度定义：确定数据细节层次（如交易事实表按 “交易日 + 账户 + 交易类型” 粒度存储），避免数据冗余或不足。

3. 物理模型设计
表结构设计：根据逻辑模型创建物理表，指定字段类型（如金额用 DECIMAL (18,2)）、主键、分区键（如按时间分区）。
存储优化：针对高频查询场景设计索引（如交易事实表按 “账户 ID + 交易时间” 创建组合索引），冷热数据分离（近期数据存高性能存储，历史数据归档）。

三、数据接入阶段
1. 数据源梳理
内部数据源：核心业务系统（如核心账务系统、信贷系统）、渠道系统（网银、手机银行）、日志系统等；
外部数据源：征信数据（如央行征信中心）、第三方数据（如工商信息、舆情数据）、监管报送数据。

2. 数据集成方案设计
ETL/ELT 工具选型：
批量数据：使用 Kettle、DataStage、Spark ETL 等工具，例如每日凌晨同步核心系统交易数据；
实时数据：通过 Kafka、Flink 等流处理框架，捕捉实时交易（如支付流水）。
数据同步策略：
全量同步：首次加载历史数据（如过去 5 年的交易记录）；
增量同步：通过日志解析（如 Oracle Goldengate）或时间戳标记，每日仅同步变化数据。

3. 数据接入规范
接口标准化：定义统一的数据接口格式（如 JSON、Parquet），制定字段映射规则（如源系统 “性别代码” 映射为数仓 “男 / 女”）。
数据血缘追踪：通过元数据管理工具（如 Atlas、DataHub）记录数据从源头到数仓的流转路径，便于问题溯源。

四、数据清洗与预处理
1. 数据质量校验
完整性检查：修复缺失值（如客户地址缺失时用 “未知” 填充），剔除无效记录（如交易金额为 0 的异常数据）；
一致性检查：统一数据格式（如日期格式统一为 “YYYY-MM-DD”），修正矛盾数据（如账户状态为 “活跃” 但已销户）；
唯一性检查：通过主键或唯一标识（如交易流水号）去重，避免重复数据影响分析。

2. 敏感数据处理
脱敏规则：
替换脱敏：身份证号前 6 位和后 4 位保留，中间用 “*” 替换（如 110101********1234）；
模糊处理：客户姓名用 “张 *”“李 **” 显示；
加密存储：银行卡号通过 AES 加密后存储，查询时解密。
合规审计：记录脱敏操作日志，确保符合《银行业数据安全管理规范》。

3. 数据标准化
编码统一：如将源系统不同的 “交易类型编码” 映射为统一的业务描述（如 “001” 统一为 “活期存款”）；
单位转换：金额统一为人民币（CNY），汇率按央行当日中间价换算。

五、主题汇总与指标构建
1. 主题层（DWD/DWS）建设
明细层（DWD）：基于清洗后的数据，按主题域存储明细记录（如客户主题下的客户基本信息明细表），保留原始数据细节；
汇总层（DWS）：按维度聚合数据，例如：
客户交易汇总表：按 “客户 ID + 年月” 统计交易笔数、金额、频率；
机构业绩汇总表：按 “支行 + 季度” 统计存款余额、贷款发放量。

2. app层 指标体系构建
原子指标：不可再拆分的基础指标（如 “交易金额”“客户数”）；
派生指标：基于原子指标计算（如 “日均存款余额”= 月内每日存款余额之和 / 天数）；
复合指标：多维度组合指标（如 “华北地区信用卡客户逾期率”= 逾期客户数 / 总客户数）。
指标分层：按业务场景划分（如风控指标、运营指标、财务指标），建立指标字典文档。

3. 数据立方体（Cube）设计
针对高频分析场景（如按 “时间 + 地域 + 产品” 维度分析营收），预计算多维聚合结果，提升查询效率，例如使用 Kylin 构建 OLAP Cube。

六、数据计算与服务开发
1. 计算任务开发
批量计算：使用 Spark SQL、Hive 编写离线计算脚本，例如每日凌晨计算客户分层指标（RFM 模型）；
实时计算：通过 Flink SQL 处理实时数据流， 如交易反欺诈实时预警（检测异常交易模式）。
复杂模型集成：对接机器学习平台（如 TensorFlow、PaddlePaddle），将风控模型（如信用评分卡）结果写入数仓。

2. 数据服务接口开发
API 接口：基于 Spring Boot、Python Flask 开发 RESTful 接口，为前端报表、APP 提供数据服务（如客户画像查询接口）；
数据共享平台：通过 ODS（操作数据存储）层向各业务系统提供标准化数据，避免重复取数。

3. 调度与监控体系
任务调度：使用 Airflow、Oozie 编排 ETL 与计算任务，设置依赖关系（如先同步交易数据，再计算汇总指标）；
实时监控：通过 Prometheus、Grafana 监控任务运行状态（耗时、成功率），异常时自动告警（如任务失败短信通知）。

七、测试与审核阶段
1. 功能测试
数据一致性测试：对比数仓数据与源系统数据，确保清洗、聚合后指标无偏差（如数仓统计的 “今日交易总额” 与核心系统一致）；
业务逻辑测试：验证指标计算逻辑是否符合需求（如 “逾期天数” 计算是否正确）；
接口可用性测试：模拟前端调用数据服务接口，测试响应时间、返回数据准确性。

2. 性能测试
压力测试：模拟大量用户并发查询（如 1000 个用户同时访问报表），测试系统吞吐量与响应时间；
大数据量测试：加载 10 亿级交易数据，测试批量计算任务的耗时（如全量风控模型跑批是否在 4 小时内完成）。

3. 合规与安全审核
数据合规性审核：检查敏感数据脱敏是否符合监管要求，权限控制是否按角色隔离（如客户经理只能查看分管客户的数据）；
代码审计：审核 ETL 脚本、计算代码是否存在逻辑漏洞（如空值处理不当导致计算错误）；
应急预案审核：评估数据异常时的回滚方案（如误删数据时的恢复流程）。

八、上线与运维阶段
1. 上线部署
灰度发布：先在小范围业务场景（如某分行试点）上线，观察 1-2 周确认无问题后全量推广；
数据迁移：制定历史数据迁移方案，确保新旧系统数据无缝衔接（如切换当日的交易数据实时同步）。

2. 运维体系建设
数据质量监控：通过规则引擎（如 Great Expectations）每日检查数据完整性、一致性，发现问题自动触发告警；
成本优化：定期清理无效历史数据，对冷数据归档至低成本存储（如对象存储），优化计算资源调度；
版本迭代：根据业务反馈（如新增监管指标），迭代数仓模型与计算任务，遵循 “需求→设计→开发→测试→上线” 的闭环流程。

3. 用户培训与支持
为业务部门、分析师提供数仓使用培训（如如何通过 BI 工具查询数据、指标口径说明）；
建立运维支持流程，及时响应数据查询异常、指标变更等需求。
```

### 2.指标开发举例

#### 2.1 文字描述

```
比如我说一下这个银行信贷离线数仓里，“M3 + 逾期率” 这个指标是怎么算出来的。简单说，就是看看银行里逾期超过 90 天的贷款，在所有没结清贷款里占多大比例，帮银行评估贷款风险。提需求的主要是风险管理部和资产负债管理委员会，这个指标会用在定期报告、风险预警，还有给监管部门交的报表里。

先得摸清数据从哪来。核心数据都在银行的业务系统里，像贷款账户信息表记录着每笔贷款的基本情况；还款计划表写着啥时候该还钱、还多少；还款记录表记着实际还款的时间和金额。另外还有外部征信数据，不过这些原始数据毛病不少，比如还款记录对不上、账户状态错乱，而且都是第二天才能同步到数仓。

数据进了数仓得分层处理。最底层的 ODS 层就像个大仓库，直接原样复制业务系统的数据，每天凌晨用 Sqoop 工具把新数据拉进来，顺便清理掉已经结清、取消的无效贷款。往上到 DWD 层，就得把还款计划和实际还款记录关联起来，算出每笔还款到底逾期了几天、多少钱。再到 DWS 层，按贷款 ID 汇总，看看每笔贷款的最大逾期天数、总逾期金额，标记出哪些是 M3 + 逾期。最后在 ADS 层，把贷款余额和逾期标记拼到一起，算出 M3 + 逾期率。

算这个指标，有些细节得掰扯清楚。比如逾期天数，是按每笔还款单独算，还是按整个贷款账户算？我们选了前者，不然容易漏掉部分逾期。分母部分，得把已结清、核销的贷款踢出去，只算还没结清的。时间上，按应该还款的日期为准。

最后算出来的指标，会做成报表给银行看，超 5% 就触发预警，还能自动生成监管报表，或者开放接口给其他系统用。为了保证数据不出岔子，每天都要和业务部门核对数据，用 Airflow 监控数据处理任务，一旦指标波动超过 10%，Python 脚本就会自动发消息，提醒风险经理赶紧查看处理。
```

#### 2.2 具体步骤

```
信贷离线数仓项目："M3 + 逾期率" 指标计算全流程
1. 需求分析
业务背景：银行需要监控贷款资产质量，评估逾期超过 90 天（M3+）的风险贷款占比。
需求方：风险管理部、资产负债管理委员会
指标定义：
分子：当前逾期天数超过 90 天的贷款余额总和
分母：所有未结清贷款的余额总和
公式：M3 + 逾期率 = 逾期 90 天以上贷款余额 / 总贷款余额 × 100%
应用场景：
定期资产质量报告（日 / 周 / 月报）
风险预警阈值（如超过 5% 触发预警）
监管报送（如银保监会 1104 报表）
2. 数据源调研与取数
原始数据来源：
核心业务系统（ODS 层）：
ods_loan_account：贷款账户信息表
字段：loan_id（贷款 ID）、cust_id（客户 ID）、loan_status（贷款状态）、disbursement_date（放款日期）、maturity_date（到期日期）、current_balance（当前余额）
ods_repayment_schedule：还款计划表
字段：schedule_id（计划 ID）、loan_id、due_date（应还日期）、due_amount（应还金额）
ods_repayment_record：还款记录表
字段：record_id（记录 ID）、loan_id、actual_repayment_date（实际还款日期）、actual_repayment_amount（实际还款金额）
外部征信系统（ODS 层）：
ext_credit_bureau：征信报告表
字段：cust_id、report_date（报告日期）、credit_score（征信分数）
数据质量问题：
还款记录可能存在未匹配到对应计划的情况（需处理脏数据）
部分账户状态异常（如 "已结清" 但仍有余额）
数据延迟（T+1 同步）
3. 数仓分层设计与数据流转
ODS 层（原始数据层）
表结构：直接同步源系统表结构
ETL 任务：每日凌晨通过 Sqoop 从业务库抽取增量数据
数据清洗：
-- 示例：过滤无效贷款账户（ODS层清洗）
INSERT OVERWRITE TABLE ods_loan_account_daily
SELECT 
    *
FROM ods_loan_account
WHERE loan_status NOT IN ('CLOSED', 'CANCELLED')  -- 排除已结清和已取消的贷款
  AND disbursement_date <= current_date();  -- 只保留已放款的贷款
  
DWD 层（明细数据层）
核心表：
dwd_loan_repayment_detail（贷款还款明细表）
关联 ods_loan_account、ods_repayment_schedule、ods_repayment_record
计算每个还款计划的逾期天数和逾期金额
  
-- DWD层：计算每笔还款的逾期状态
SELECT 
    ls.loan_id,
    ls.schedule_id,
    ls.due_date,
    ls.due_amount,
    lr.actual_repayment_date,
    lr.actual_repayment_amount,
    CASE 
        WHEN lr.actual_repayment_date IS NULL AND current_date() > ls.due_date 
            THEN DATEDIFF(current_date(), ls.due_date)  -- 未还款且已过还款日
        WHEN lr.actual_repayment_date > ls.due_date 
            THEN DATEDIFF(lr.actual_repayment_date, ls.due_date)  -- 已还款但逾期
        ELSE 0  -- 正常还款或未到还款日
    END AS overdue_days,
    CASE 
        WHEN lr.actual_repayment_date IS NULL AND current_date() > ls.due_date 
            THEN ls.due_amount  -- 未还款且已过还款日
        WHEN lr.actual_repayment_date > ls.due_date AND lr.actual_repayment_amount < ls.due_amount 
            THEN ls.due_amount - lr.actual_repayment_amount  -- 部分逾期
        ELSE 0  -- 正常还款或未到还款日
    END AS overdue_amount
FROM ods_repayment_schedule ls
LEFT JOIN ods_repayment_record lr 
    ON ls.schedule_id = lr.schedule_id 
    AND lr.is_valid = 1  -- 只关联有效还款记录
    
DWS 层（汇总数据层）
核心表：
dws_loan_overdue_metrics（贷款逾期指标表）
按贷款 ID 汇总逾期信息

-- DWS层：按贷款ID汇总逾期指标
SELECT 
    loan_id,
    MAX(overdue_days) AS max_overdue_days,  -- 最大逾期天数
    SUM(overdue_amount) AS total_overdue_amount,  -- 总逾期金额
    CASE 
        WHEN MAX(overdue_days) > 90 THEN 1 ELSE 0 
    END AS is_m3_plus_overdue  -- 是否M3+逾期
FROM dwd_loan_repayment_detail
GROUP BY loan_id;

dws_loan_balance_daily（贷款余额日报表）
-- DWS层：每日贷款余额
SELECT 
    loan_id,
    current_balance,
    loan_status,
    disbursement_date,
    maturity_date
FROM ods_loan_account_daily;

ADS 层（应用数据层）
核心表：
ads_credit_risk_daily（每日信贷风险指标）

-- ADS层：计算M3+逾期率
SELECT 
    dt AS calc_date,
    SUM(CASE WHEN is_m3_plus_overdue = 1 THEN current_balance ELSE 0 END) AS m3_plus_balance,
    SUM(current_balance) AS total_balance,
    SUM(CASE WHEN is_m3_plus_overdue = 1 THEN current_balance ELSE 0 END) / 
    NULLIF(SUM(current_balance), 0) * 100 AS m3_plus_overdue_rate
FROM (
    SELECT 
        lb.loan_id,
        lb.current_balance,
        od.is_m3_plus_overdue,
        '${dt}' AS dt  -- 计算日期，通过参数传入
    FROM dws_loan_balance_daily lb
    LEFT JOIN dws_loan_overdue_metrics od 
        ON lb.loan_id = od.loan_id
    WHERE lb.data_date = '${dt}'  -- 每日数据
) t
GROUP BY dt;

4. 加工口径的确定
关键争议点：
逾期天数计算：
方案 1：按每笔还款计划单独计算（本案例采用）
方案 2：按贷款账户整体计算（可能掩盖部分逾期）
分母范围：
是否包含已到期但未结清的贷款？（最终决定包含）
是否包含不良贷款核销后的余额？（最终决定排除）
时间窗口：
按 "应还日期" 还是 "实际还款日期" 统计？（最终采用应还日期）

最终口径文档：

**M3+逾期率指标定义**
1. 统计日期：每日凌晨跑批，统计截至前一日的数据
2. 逾期定义：实际还款日期 > 应还日期
3. M3+标准：任何一笔还款计划的逾期天数 > 90天
4. 分母排除：已结清贷款、核销贷款、在途贷款（放款日=统计日）
5. 数据来源：核心系统T+1数据（当日变更次日生效）

5. 指标计算与应用
最终 SQL：
-- 生产环境ADS层指标计算
INSERT OVERWRITE TABLE ads_credit_risk_daily PARTITION (dt='${dt}')
SELECT 
    '${dt}' AS calc_date,
    SUM(CASE WHEN is_m3_plus_overdue = 1 THEN current_balance ELSE 0 END) AS m3_plus_balance,
    SUM(current_balance) AS total_balance,
    SUM(CASE WHEN is_m3_plus_overdue = 1 THEN current_balance ELSE 0 END) / 
    NULLIF(SUM(current_balance), 0) * 100 AS m3_plus_overdue_rate,
    COUNT(DISTINCT CASE WHEN is_m3_plus_overdue = 1 THEN loan_id ELSE NULL END) AS m3_plus_loan_count,
    COUNT(DISTINCT loan_id) AS total_loan_count,
    CURRENT_TIMESTAMP() AS update_time
FROM (
    SELECT 
        lb.loan_id,
        lb.current_balance,
        od.is_m3_plus_overdue
    FROM dws_loan_balance_daily lb
    LEFT JOIN dws_loan_overdue_metrics od 
        ON lb.loan_id = od.loan_id
    WHERE lb.data_date = '${dt}'
      AND lb.loan_status NOT IN ('CLOSED', 'WRITTEN_OFF')  -- 排除已结清和核销的贷款
      AND lb.disbursement_date < '${dt}'  -- 排除当日放款的在途贷款
) t;

下游应用：
BI 报表：通过 Tableau/PowerBI 展示趋势图
风险预警：当指标超过阈值（如 5%）触发邮件 / 短信通知
监管报送：自动生成 1104 报表中的资产质量部分
数据产品：提供 API 接口给其他系统调用
6. 质量保障与监控
数据校验：
每日与业务部门核对关键日期的指标值
建立波动阈值监控（如单日变动超过 ±10% 触发告警）
SLA 保障：
任务调度：Airflow 监控 ETL 全链路，超时自动重试
数据对账：ODS→DWD→DWS 层的行数 / 金额一致性校验

异常处理部分使用python完成

# Python脚本示例：指标异常自动告警
def check_m3_overdue_rate():
    today_rate = get_latest_metric('m3_plus_overdue_rate')
    yesterday_rate = get_metric_history('m3_plus_overdue_rate', days=1)
    
    if abs(today_rate - yesterday_rate) / yesterday_rate > 0.1:  # 波动超过10%
        send_alert(
            title="M3+逾期率异常波动",
            content=f"今日M3+逾期率: {today_rate}%, 较昨日{yesterday_rate}%变动超过10%",
            receivers=["risk_manager@example.com"]
        )
        

```

这个案例展示了一个完整的信贷指标从需求到落地的全流程：

1. **需求分析**：明确业务定义和应用场景
2. **数据源调研**：识别所需字段和数据质量问题
3. **数仓分层加工**：从 ODS→DWD→DWS→ADS 层的逐层抽象
4. **口径标准化**：解决业务争议点，形成书面规范
5. **指标计算**：SQL 实现和 ETL 调度
6. **质量保障**：校验、监控、告警机制

### 3. 银行信贷业务口径举例

| 业务口径名称               | 数仓分层及关联表                                             | 涉及字段                                                     | 加工逻辑                                                     | 业务含义                                                     |
| -------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ |
| 个人客户有效授信户数       | ODS 层：`ods_loan_apply`（贷款申请单表）、`dim_customer`（客户维度表） DWD 层：`dwd_loan_apply_clean`（清洗后的贷款申请事实表） | `customer_id`（客户标识）、`apply_status`（申请状态，如 “审批通过” ）、`customer_type`（客户类型，筛选 “个人” ） | 1. 从`ods_loan_apply`关联`dim_customer`，筛选`customer_type = '个人'`； 2. 关联`dwd_loan_apply_clean`，取`apply_status = '审批通过'`的`customer_id`去重计数。 | 统计银行对个人客户成功授信的数量，反映个人信贷业务覆盖规模，用于评估市场拓展成果。 |
| 企业贷款平均放款利率       | DWS 层：`dws_loan_issue_agg`（放款汇总宽表） ODS 层：`ods_loan_contract`（贷款合同表） | `loan_amt`（放款金额）、`interest_rate`（合同利率 ）、`customer_type`（客户类型，筛选 “企业” ） | 1. 从`ods_loan_contract`关联`dws_loan_issue_agg`，筛选`customer_type = '企业'`； 2. 以`loan_amt`为权重，计算`(sum(loan_amt * interest_rate) / sum(loan_amt))` 。 | 体现企业贷款业务的平均收益水平，辅助利率定价策略优化、盈利分析，对比市场利率判断竞争力。 |
| 房贷逾期 90 天以上金额占比 | DWD 层：`dwd_loan_repay`（还款事实表）、`dwd_loan_basic`（贷款基础信息表） DIM 层：`dim_product`（产品维度表，筛选 “房贷” ） | `overdue_days`（逾期天数 ）、`loan_balance`（贷款余额 ）、`product_code`（产品编码，标识 “房贷” ） | 1. 从`dwd_loan_basic`关联`dim_product`，筛选`product_code`为房贷类； 2. 关联`dwd_loan_repay`，筛选`overdue_days >= 90`； 3. 计算（逾期 90 天以上贷款余额总和 / 房贷总余额 ）* 100% 。 | 衡量房贷资产质量，重点关注高风险逾期敞口，为拨备计提、风险处置（如催收、资产证券化 ）提供依据。 |
| 消费贷首贷客户数           | ODS 层：`ods_customer_credit`（客户信贷记录总表） DWD 层：`dwd_customer_first_loan`（首贷标识表，可通过窗口函数生成 ） | `customer_id`（客户标识）、`loan_type`（贷款类型，筛选 “消费贷” ）、`first_loan_flag`（首贷标记，如 1 为首次 ） | 1. 从`ods_customer_credit`筛选`loan_type = '消费贷'`； 2. 关联`dwd_customer_first_loan`，取`first_loan_flag = 1`的`customer_id`去重计数。 | 统计消费贷新客拓展数量，评估消费贷获客策略效果（如营销活动、渠道投放 ），区分新老客制定运营方案。 |
| 小微企业贷款不良率         | DWS 层：`dws_loan_risk_agg`（风险汇总宽表） DIM 层：`dim_customer`（客户维度表，筛选 “小微企业” ） | `non_performing_balance`（不良余额，如逾期 90 天 +、违约等认定 ）、`total_loan_balance`（小微企业贷款总余额 ） | 1. 从`dim_customer`筛选`customer_type = '小微企业'`，关联`dws_loan_risk_agg`； 2. 计算（`non_performing_balance` / `total_loan_balance` ）* 100% 。 | 反映小微企业贷款业务的风险水平，是监管关注指标，用于调整风控策略（如准入标准、担保要求 ）、资源倾斜决策。 |
| 信用卡分期笔均金额         | DWD 层：`dwd_credit_card_install`（信用卡分期事实表） ODS 层：`ods_credit_card_trade`（信用卡交易表，关联分期交易 ） | `install_amt`（分期金额）、`install_count`（分期笔数 ）      | 1. 从`dwd_credit_card_install`提取`install_amt`和`install_count`； 2. 计算`sum(install_amt) / sum(install_count)` 。 | 体现信用卡分期业务的单均规模，分析客户分期需求偏好（小额高频 / 大额低频 ），辅助分期营销（如额度调整、手续费定价 ）。 |
| 车贷还款及时率             | DWD 层：`dwd_vehicle_loan_repay`（车贷还款事实表） DIM 层：`dim_loan`（贷款维度表，筛选 “车贷” ） | `repay_due_date`（应还款日）、`repay_actual_date`（实际还款日 ）、`loan_type`（贷款类型，标识 “车贷” ） | 1. 从`dim_loan`筛选`loan_type = '车贷'`，关联`dwd_vehicle_loan_repay`； 2. 标记`repay_actual_date <= repay_due_date`为及时还款，计算（及时还款笔数 / 车贷总还款笔数 ）* 100% 。 | 衡量车贷客户还款履约情况，作为风控模型变量（评估客户信用 ），也用于优化催收计划（区分高 / 低风险客群 ）。 |
| 公积金贷年龄分布占比       | DWD 层：`dwd_housing_fund_loan`（公积金贷事实表） DIM 层：`dim_customer`（客户维度表，含`customer_age`字段 ） | `customer_age`（客户年龄）、`loan_type`（贷款类型，筛选 “公积金贷” ） | 1. 从`dwd_housing_fund_loan`关联`dim_customer`，筛选`loan_type = '公积金贷'`； 2. 按年龄区间（如 20 - 30 岁、30 - 40 岁等 ）分组，计算每组客户数占公积金贷总客户数的比例。 | 分析公积金贷客群年龄结构，为产品迭代（如针对年轻客群简化流程、 older 客群优化额度 ）、营销触达（选渠道、设计话术 ）提供依据。 |
| 个人经营贷担保方式占比     | DWD 层：`dwd_business_loan_guarantee`（经营贷担保事实表） DIM 层：`dim_loan`（贷款维度表，筛选 “个人经营贷” ） | `guarantee_type`（担保方式，如抵押、质押、保证 ）、`loan_type`（贷款类型，标识 “个人经营贷” ） | 1. 从`dim_loan`筛选`loan_type = '个人经营贷'`，关联`dwd_business_loan_guarantee`； 2. 按`guarantee_type`分组，计算每组贷款笔数占经营贷总笔数的比例。 | 了解个人经营贷业务的风险缓释手段分布，评估担保有效性（如抵押占比高则资产保障强 ），指导风控政策（如鼓励优质担保方式 ）。 |
| 信贷资产地域集中度         | DWS 层：`dws_loan_geo_agg`（信贷地域汇总宽表） DIM 层：`dim_region`（地域维度表，含省 / 市 / 区等层级 ） | `loan_balance`（贷款余额）、`region_code`（地域编码 ）       | 1. 从`dws_loan_geo_agg`关联`dim_region`，按地域层级（如省级 ）分组； 2. 计算各地区贷款余额占总信贷余额的比例，找出占比高的前几位区域。 | 评估信贷资产在地理区域的分布集中情况，防范区域经济波动（如某省产业下行 ）引发的集中风险，辅助区域授信策略调整。 |



 

### 4.银行信贷离线数仓详解版v2.0--文字描述

信贷离线数仓项目全流程详解（百万级客户规模）

```
我现在介绍一下银行做的信贷离线数仓项目，客户体量大概有几百万，数据量挺大的。当时我们做的时候，第一步是把银行各个系统的数据摸清楚：核心业务系统每天新增 5GB，全量 200TB；信贷管理系统每天 3GB，全量 100TB，还有征信、信用卡这些系统，加起来每天得处理十多 GB 的数据。而且数据特点也挺明显，客户 ID 这些字段都是百万级的唯一值，有些大客户的交易记录能占 10% 以上，部分风险指标还得半天内就得算出来，实时性要求高。

我们乙方团队一共 18 个人，项目经理负责整体协调，俩架构师专门设计数仓框架和优化性能，三个建模师搞表结构和数据字典，五个 ETL 工程师处理数据清洗转换，俩数据质量工程师盯着数据对错，三个 BI 工程师做报表，还有俩测试工程师把关。甲方那边配了 8 个人，包括业务专家、数据负责人和运维团队，一起配合。

数仓设计这块，我们分了客户、产品、账户、交易、风险、财务、运营这几个主题域，就像把不同类型的数据分门别类放好。比如客户主题里有基本信息、征信评分，风险主题里有逾期记录和五级分类。事实表和维度表也做了优化，像贷款申请表按申请日期分区、客户 ID 分桶，用 ORC 格式存；维度表比如客户表做成广播表，每天全量更新，产品表按类型分区方便查询。

性能优化上我们下了不少功夫。ETL 处理时，遇到数据倾斜就给客户 ID 加随机前缀，分两阶段聚合；并行计算调大 Spark 的并行度，用分区剪枝减少数据扫描。存储方面，近 3 个月热数据放 SSD（固态硬盘），3 个月到 1 年的温数据放 HDD（机械硬盘），1 年以上冷数据归档到对象存储，还建了 Bitmap（位图） 索引加速查询。查询这块，常用的指标提前算好存在物化视图里，用 Kylin 预计算多维立方体，调优 Spark 的 Shuffle 参数。

需求这块，风险管理部要看逾期率、不良率，信贷管理部关注贷款发放量和审批效率，财务部门要算利息收入，合规部得报监管报表。优先级最高的是逾期率实时监控和五级分类，一期就得上，客户 360 视图也在一期做，风险预警模型放二期。

建模流程从 ODS 层原始数据开始，DWD 层清洗标准化，比如客户表统一手机号格式，DWS 层按主题聚合，像客户基础信息和信用指标，ADS 层做成宽表，比如客户 360 视图关联了申请、放款、还款数据，逾期分析宽表整合了还款记录和产品信息。

算的指标里，M3 逾期率是逾期 61-90 天的贷款余额除以总余额，不良率是次级、可疑、损失类贷款余额占比，贷款收益率是利息收入除以平均贷款余额。数据字典里把每个表和字段的意思、计算口径都写清楚，元数据管理跟踪数据来源和变更。

上线的时候先测单元测试、集成测试，再做性能测试，模拟 1000 万客户、5 亿条交易记录，要求核心任务 4 小时内跑完，90% 报表 30 秒内出结果。灰度发布分四阶段，从 1% 数据到全量切换，硬件配了 50 台计算节点、30 台存储节点，每台存储节点带 24TB 机械硬盘和 2TB 固态。

项目做完后，指标计算时效从 3 天缩短到半天，风险预警覆盖率从 30% 提到 95%，监管报表生成从 5 天到 1 天，业务人员自己查数据的比例从 20% 到 75%。数据质量方面，设了阈值监控完整性、准确性，比如字段非空率要超 99.9%，异常了就通过短信钉钉告警，用 ELK 查原因，小问题补数，大问题回滚数据。总的来说，这个项目通过分层设计、性能优化和严格的质量控制，给银行搭建了一个能处理百万级客户数据的信贷数仓平台，满足了各部门的数据分析需求。
```



####  1. 数据调研与评估（百万级客户）

##### 1.1 数据源

```
系统名称	数据量（日增量） 数据量（全量）	 数据类型	               同步频率
核心业务系统	5GB	           200TB	客户信息、账户信息、交易记录	     每日全量
信贷管理系统	3GB	           100TB	贷款申请、审批、放款记录	      每日增量
征信查询系统	1GB	           50TB	     人行征信报告	                  每日增量
信用卡系统	2GB	            80TB	  信用卡交易、还款记录	        每日增量
财务系统	500MB	        20TB	   会计分录、财务报表	          每日增量
外部数据	200MB	        10TB	   行业数据、黑名单、反欺诈	        每周增量
```

##### 1.2 数据特点

高基数字段：客户 ID、账户 ID、交易流水号等字段的唯一值超过百万

数据倾斜：部分大客户的交易记录占比超过 10%

实时性要求：部分风险指标需要 T+0.5（半日）产出

```
2.1 乙方团队（18 人）
角色	          人数	     职责
项目经理	     1	   整体项目规划、资源协调、甲方沟通、风险管理
数据仓库架构师	   2	数仓整体架构设计、性能优化、大数据技术选型
数据建模师	    3	  维度建模、表结构设计、数据字典编写、模型性能调优
ETL 开发工程师	5	  数据抽取、清洗、转换、加载开发，分布式计算优化
数据质量工程师	   2	数据校验规则制定、数据质量监控平台开发、异常处理策略
BI 开发工程师	3	  指标计算、报表开发、数据可视化、自助分析工具开发
测试工程师	    2	  功能测试、集成测试、性能测试、自动化测试框架搭建

2.2 甲方团队（8 人）
业务专家（3 人）：各业务线提供领域知识
数据 owner（2 人）：协调数据权限和解释数据含义
运维团队（3 人）：提供基础设施支持和生产环境维护
```

##### **1.3 **事实表

| **表名**                 | **优化策略**                                                 |
| ------------------------ | ------------------------------------------------------------ |
| `fact_loan_application`  | 按`apply_date`分区，按`customer_id`分桶，采用 ORC 列式存储   |
| `fact_loan_disbursement` | 按`disburse_date`分区，按`loan_account_id`分桶，采用 ZSTD 压缩 |
| `fact_repayment`         | 按`due_date`分区，按`loan_account_id`分桶，使用 Bucket Pruning 优化查询 |
| `fact_risk_evaluation`   | 按`eval_date`分区，按`customer_id`分桶，支持增量更新         |

##### **1.4 维度表**

| **表名**           | **优化策略**                       |
| ------------------ | ---------------------------------- |
| `dim_customer`     | 广播表（小表），每日全量更新       |
| `dim_product`      | 按`product_type`分区，支持分区剪枝 |
| `dim_organization` | 广播表，静态数据，变更频率低       |
| `dim_date`         | 广播表，预生成 10 年数据           |

#### **2. 性能优化方案**

##### **2**.1 ETL 优化

- 数据倾斜处理
  - 对倾斜的`customer_id`增加随机前缀
  - 使用两阶段聚合（先局部聚合，再全局聚合）
- 并行计算
  - 增加 Spark 并行度（cores 数 ×executor 数）
  - 使用分区剪枝减少数据扫描量
- 增量同步
  - 基于业务时间戳（如`update_time`）的增量抽取
  - 使用 CDC（Change Data Capture）技术捕获数据变更

##### **2.2 存储优化**

- 冷热数据分离
  - 近 3 个月数据存储在 SSD（热数据）
  - 3 个月～1 年数据存储在 HDD（温数据）
  - 超过 1 年数据归档到对象存储（冷数据）
- 索引优化
  - 对高频查询字段（如`loan_account_id`）创建 Bitmap 索引
  - 使用 Iceberg 的 Hidden Partition 加速分区过滤

##### **2.3 查询优化**

- 预计算
  - 对常用报表和指标建立物化视图
  - 使用 Kylin 预计算多维立方体
- 查询引擎调优
  - 调整 Spark Shuffle 参数（如`spark.shuffle.file.buffer`）
  - 使用 Vectorized Reader 加速 ORC 文件读取

#### **3. 需求调研与分析**

##### **3.1 核心需求**

| **部门**       | **需求类型**       | **典型指标**                                     |
| -------------- | ------------------ | ------------------------------------------------ |
| **风险管理部** | 资产质量监控       | M1/M2/M3 逾期率、不良率、拨备覆盖率、迁徙率      |
| **信贷管理部** | 业务运营分析       | 贷款发放量、审批通过率、平均审批时长、额度使用率 |
| **财务会计部** | 财务核算与报表     | 利息收入、手续费收入、拨备计提、利润贡献度       |
| **市场营销部** | 客户分层与精准营销 | 高价值客户占比、交叉销售率、客户流失预警         |
| **合规部**     | 监管报送与合规检查 | 1104 报表、集中度指标、反洗钱监控                |

##### **3.2 需求优先级矩阵**

| **需求**         | **重要性** | **紧急性** | **实施阶段** |
| ---------------- | ---------- | ---------- | ------------ |
| 逾期率实时监控   | 高         | 高         | 一期         |
| 五级分类自动计算 | 高         | 中         | 一期         |
| 客户 360 视图    | 中         | 高         | 一期         |
| 风险预警模型     | 高         | 低         | 二期         |
| 盈利分析         | 中         | 中         | 二期         |

#### **4. 数仓设计与实现**

##### **4.1 整体架构**

- **数据源层**：各业务系统数据库
- **ODS 层**：原始数据层，保持数据原貌
- **DWD 层**：明细数据层，清洗、规范化数据
- **DWS 层**：汇总数据层，按主题域聚合
- **ADS 层**：应用数据层，面向业务的宽表和指标

##### **4.2 主题域划分**

| **主题域**   | **包含内容**                             |
| ------------ | :--------------------------------------- |
| **客户主题** | 客户基本信息、征信信息、关联关系、评分卡 |
| **产品主题** | 贷款产品定义、利率规则、期限结构         |
| **账户主题** | 贷款账户信息、余额变动、还款计划         |
| **交易主题** | 放款记录、还款记录、利息计算             |
| **风险主题** | 逾期记录、五级分类、风险预警             |
| **财务主题** | 利息收入、费用、拨备、利润               |
| **运营主题** | 业务流程、审批节点、客户经理绩效         |

##### **4.3 总线矩阵设计**

| **业务过程** | **客户维度** | **产品维度** | **账户维度** | **时间维度** | **地域维度** |
| ------------ | ------------ | ------------ | ------------ | ------------ | ------------ |
| 贷款申请     | ✅            | ✅            | ✅            | ✅            | ✅            |
| 贷款审批     | ✅            | ✅            | ✅            | ✅            |              |
| 贷款发放     | ✅            | ✅            | ✅            | ✅            |              |
| 还款操作     | ✅            | ✅            | ✅            | ✅            |              |
| 逾期管理     | ✅            | ✅            | ✅            | ✅            |              |
| 五级分类     | ✅            | ✅            | ✅            | ✅            |              |

##### **4.4 核心表设计（部分）**

###### **维度表**

| **表名**           | **字段示例**                                                 | **说明**   |
| ------------------ | ------------------------------------------------------------ | ---------- |
| `dim_customer`     | `customer_id`, `name`, `id_card`, `phone`, `credit_score`, `customer_type` | 客户维度表 |
| `dim_product`      | `product_id`, `product_name`, `product_type`, `interest_rate`, `term_days` | 产品维度表 |
| `dim_organization` | `org_id`, `org_name`, `parent_id`, `region`, `org_level`     | 机构维度表 |
| `dim_date`         | `date_key`, `year`, `quarter`, `month`, `day`, `is_weekend`  | 时间维度表 |

###### **事实表**

| **表名**                 | **字段示例**                                                 | **说明**         |
| ------------------------ | ------------------------------------------------------------ | ---------------- |
| `fact_loan_application`  | `app_id`, `customer_id`, `product_id`, `apply_date`, `apply_amount`, `approve_status` | 贷款申请表事实表 |
| `fact_loan_disbursement` | `disburse_id`, `app_id`, `customer_id`, `product_id`, `disburse_date`, `disburse_amount` | 贷款发放事实表   |
| `fact_repayment`         | `repayment_id`, `loan_account_id`, `due_date`, `actual_date`, `due_amount`, `actual_amount`, `overdue_days` | 还款事实表       |
| `fact_risk_evaluation`   | `eval_id`, `customer_id`, `loan_account_id`, `eval_date`, `risk_score`, `risk_level` | 风险评估事实表   |

###### **宽表（ADS 层）**

| **表名**                    | **关联表**                                                   | **用途**          |
| --------------------------- | ------------------------------------------------------------ | ----------------- |
| `ads_customer_360`          | `dim_customer`, `fact_loan_application`, `fact_loan_disbursement`, `fact_repayment` | 客户 360 视图宽表 |
| `ads_loan_overdue_analysis` | `fact_repayment`, `dim_product`, `dim_organization`, `dim_date` | 逾期分析宽表      |
| `ads_risk_metrics_daily`    | `fact_risk_evaluation`, `fact_loan_disbursement`, `dim_product` | 风险指标日报表    |
| `ads_financial_analysis`    | `fact_repayment`, `dim_product`, `dim_organization`, `dim_date` | 财务分析宽表      |

#### **5. 建模流程与分层实现**

##### **5.1 客户主题建模流程**

1. ODS 层
   - 从核心系统同步`customer_info`表
   - 从征信系统同步`credit_report`表
2. DWD 层
   - 清洗客户表，标准化手机号、身份证号
   - 关联征信报告，计算信用评分
3. DWS 层
   - 构建`dws_customer_basic_info`（客户基础信息）
   - 构建`dws_customer_credit_metrics`（客户信用指标）
4. ADS 层
   - 构建`ads_customer_360`（客户 360 视图）
   - 关联账户、交易、风险数据

##### **5.2 风险主题建模流程**

1. ODS 层
   - 从信贷系统同步`loan_account`表
   - 从还款系统同步`repayment_schedule`和`repayment_record`表
2. DWD 层
   - 计算每笔还款的逾期天数和逾期金额
   - 关联账户信息，标记五级分类状态
3. DWS 层
   - 构建`dws_loan_overdue_daily`（每日逾期信息）
   - 构建`dws_loan_risk_classification`（贷款风险分类）
4. ADS 层
   - 构建`ads_risk_metrics_daily`（每日风险指标）
   - 计算 M1/M2/M3 逾期率、不良率等

#### **6. 指标体系建设**

##### **6.1 核心指标分类**

| **类别**     | **指标示例**                                                 |
| ------------ | ------------------------------------------------------------ |
| **资产质量** | M1 逾期率（逾期 1-30 天）、M2 逾期率（逾期 31-60 天）、M3 逾期率（逾期 61-90 天）、不良率、拨备覆盖率 |
| **业务规模** | 贷款余额、新增贷款额、贷款发放笔数、客户数                   |
| **业务效率** | 平均审批时长、审批通过率、合同签订率                         |
| **收益指标** | 利息收入、手续费收入、净息差、资产收益率                     |
| **风险指标** | 单一客户集中度、行业集中度、区域集中度、迁徙率               |

##### **6.2 指标计算示例**

- **M3 逾期率**：`SUM(CASE WHEN overdue_days > 60 AND overdue_days <= 90 THEN current_balance ELSE 0 END) / SUM(current_balance)`
- **不良率**：`SUM(CASE WHEN risk_classification IN ('次级', '可疑', '损失') THEN current_balance ELSE 0 END) / SUM(current_balance)`
- **贷款收益率**：`SUM(interest_income) / AVG(loan_balance)`

#### **7. 数据字典与元数据管理**

##### **7.1 数据字典内容**

- **表定义**：表名、表描述、创建时间、负责人
- **字段定义**：字段名、字段类型、字段描述、是否主键、关联关系
- **业务口径**：指标计算公式、数据来源、计算频率
- **质量标准**：字段的完整性、准确性、唯一性要求

##### **7.2 元数据管理**

- **血缘关系**：记录每个表的数据来源和去向
- **变更记录**：记录表结构、字段含义、计算逻辑的变更历史
- **使用情况**：记录表的访问频率、使用部门、下游依赖

#### **8. 上线流程**

##### **8.1 测试阶段**

1. **单元测试**：对每个 ETL 任务进行功能测试
2. **集成测试**：验证跨表关联和指标计算的正确性
3. **性能测试**：模拟生产环境数据量，测试 ETL 执行效率
4. **数据对账**：与业务系统手工报表核对关键指标

##### **8.2 上线阶段**

1. **灰度发布**：先在小范围（如测试分行）上线，验证稳定性
2. **全量切换**：灰度测试通过后，切换到生产环境
3. **数据回滚机制**：准备回滚脚本，出现问题时快速恢复

##### **8.3 验收阶段**

1. **功能验收**：甲方业务人员验证功能完整性
2. **性能验收**：验证 ETL 任务执行时间是否满足 SLA
3. **数据质量验收**：验证关键指标的准确性和一致性
4. **文档验收**：提交《需求规格说明书》《数据字典》《操作手册》等文档

##### **8.4 运维阶段**

1. **监控体系**：建立任务监控、指标波动监控、数据质量监控
2. **问题响应**：建立 7×24 小时响应机制，快速解决生产问题
3. **迭代优化**：根据业务反馈，定期优化数仓模型和指标计算逻辑

#### **9. 项目成果与价值**

- 交付物
  - 数仓物理模型（300 + 张表）
  - ETL 作业（200 + 个）
  - BI 报表（50 + 个）
  - 数据字典文档
  - 操作手册
- 价值提升
  - 指标计算时效从 T+3 天缩短到 T+1 天
  - 风险预警覆盖率从 30% 提升到 80%
  - 监管报表生成时间从 5 天缩短到 1 天
  - 业务人员自助查询比例从 20% 提升到 60%

#### 10. 数据质量保障（大数据量）

##### **10.1 质量监控体系**

| **监控维度** | **监控指标**                                 | **阈值设置**                  |
| ------------ | -------------------------------------------- | ----------------------------- |
| **完整性**   | 字段非空率、表行数波动                       | 非空率 > 99.9%，行数波动 <±5% |
| **准确性**   | 字段取值范围、业务规则校验（如逾期天数计算） | 异常值占比 < 0.1%             |
| **一致性**   | 跨表关联一致性（如客户 ID 在不同表的匹配率） | 匹配率 > 99.9%                |
| **及时性**   | 任务完成时间、数据延迟                       | 延迟 < 2 小时                 |

##### **10.2 异常处理流程**

1. **告警触发**：当监控指标超过阈值时，通过短信、邮件、钉钉告警
2. **根因分析**：使用 ELK 日志分析平台定位问题
3. 数据修复
   - 轻微问题：通过补数任务修正
   - 严重问题：回滚到上一版本数据，重新计算
4. **流程优化**：问题解决后，更新数据质量规则和监控阈值

#### **11. 上线流程（大数据量特殊考虑）**

##### **11.1 性能测试**

- **测试数据量**：模拟 1000 万客户、5000 万账户、5 亿条交易记录
- 测试场景
  - 全量数据加载时间
  - 复杂关联查询响应时间
  - 高峰期并发查询性能
- 性能目标
  - 核心 ETL 任务执行时间 < 4 小时
  - 90% 的报表查询响应时间 < 30 秒

##### **11.2 灰度发布策略**

1. **阶段一**：在测试环境处理真实数据量的 1%
2. **阶段二**：在生产环境影子库处理真实数据量的 10%
3. **阶段三**：在生产环境处理真实数据量的 50%
4. **阶段四**：全量切换，关闭旧系统

##### **11.3 资源保障**

- 硬件配置
  - 计算节点：50 台（每台 16 核 64GB 内存）
  - 存储节点：30 台（每台 24TB HDD + 2TB SSD）
  - 管理节点：3 台（每台 32 核 128GB 内存）
- 软件配置
  - Hadoop 集群：YARN 资源管理器
  - Spark 配置：每个 Executor 分配 4 核 16GB 内存

#### **12. 成本估算（百万级客户）**

##### **12.1 硬件成本（一次性投入）**

| **设备类型** | **数量** | **单价** | **总价**       |
| ------------ | -------- | -------- | -------------- |
| 计算节点     | 50       | ¥100,000 | ¥5,000,000     |
| 存储节点     | 30       | ¥80,000  | ¥2,400,000     |
| 管理节点     | 3        | ¥150,000 | ¥450,000       |
| 网络设备     | 10       | ¥50,000  | ¥500,000       |
| 备份设备     | 2        | ¥200,000 | ¥400,000       |
| **总计**     |          |          | **¥8,750,000** |

##### **12.2 软件成本（年度）**

| **软件类型** | **费用**       |
| ------------ | -------------- |
| 操作系统     | ¥500,000       |
| 数据库       | ¥800,000       |
| 商业 BI 工具 | ¥1,200,000     |
| 数据治理平台 | ¥1,000,000     |
| **总计**     | **¥3,500,000** |

##### **12.3 人力成本（项目期 2 年）**

| **角色**   | **人数** | **年薪** | **项目期成本**  |
| ---------- | -------- | -------- | --------------- |
| 项目经理   | 1        | ¥400,000 | ¥800,000        |
| 架构师     | 2        | ¥500,000 | ¥2,000,000      |
| 建模师     | 3        | ¥450,000 | ¥2,700,000      |
| 开发工程师 | 5        | ¥400,000 | ¥4,000,000      |
| 测试工程师 | 2        | ¥350,000 | ¥1,400,000      |
| **总计**   | 13       |          | **¥10,900,000** |

#### **13. 价值提升（百万级客户）**

| **指标**             | **优化前** | **优化后** | **提升幅度** |
| -------------------- | ---------- | ---------- | ------------ |
| 风险指标计算时效     | T+3 天     | T+0.5 天   | 83%          |
| 月度报表生成时间     | 5 天       | 8 小时     | 83%          |
| 即席查询响应时间     | 5 分钟     | <30 秒     | 90%          |
| 数据质量问题数       | 50 个 / 月 | <5 个 / 月 | 90%          |
| 风险预警覆盖率       | 30%        | 95%        | 217%         |
| 业务人员自助查询比例 | 20%        | 75%        | 275%         |

## 5.跑批的问题,以及解决方案举例

###    一、数据同步延迟问题

**问题表现**：离线数仓依赖 Sqoop、DataX 等工具从业务库抽数，因调度周期、网络波动或源库压力，数据采集滞后，导致跑批用的是过时数据，影响信贷风险计算、还款统计等结果 。比如信贷业务当天产生的放款、还款明细，未能及时同步到数仓，跑批计算的资产质量指标就不准确。
**解决方案**：

 

- 优化抽数工具配置，缩短调度周期（如从小时级调整为半小时级），结合增量抽数（基于时间戳、自增 ID 识别新增 / 变更数据），减少每次同步的数据量。
- 监控源库压力，在业务低峰期（如凌晨 2 - 4 点）增加抽数频次；若源库是 MySQL，可开启 binlog 实时监听，结合 Flink CDC 等实时同步工具，补充离线抽数的实时性不足。

### 二、资源冲突问题

**问题表现**：数仓跑批（通常凌晨开始，持续数小时）与即席查询（业务人员白天分析用）争抢 CPU、内存、存储 IO，导致跑批任务卡顿超时，或即席查询响应极慢。例如信贷风险团队白天查询历史不良贷款分布，因跑批残留资源占用，查询等待半小时。
**解决方案**：

 

- 划分资源队列，为跑批任务和即席查询分别分配独立资源池，通过 YARN、K8s 等集群管理工具严格控制资源使用。
- 调整跑批时间窗口，拆分大任务为多个子任务，错峰执行（如将部分非核心跑批任务移到业务低峰的中午时段）；对紧急即席查询，支持临时抢占闲置资源。

### 三、计算逻辑复杂导致跑批超时问题

**问题表现**：银行信贷场景计算逻辑繁琐，如授信额度测算需关联客户基本信息、征信数据、历史还款记录、担保资产等多维度数据，涉及多层嵌套查询、复杂聚合运算，单任务跑批时间过长（如超过 8 小时），超出窗口时间影响下游业务。
**解决方案**：

 

- 重构计算逻辑，拆解复杂 SQL 为分步计算，利用临时表缓存中间结果（但需注意临时表存储成本）；对高频复用的子逻辑，封装为公共函数或视图。
- 引入高性能计算引擎，如用 SPL 替代传统数据库存储过程。SPL 支持遍历复用、延迟游标等机制，减少数据落地次数，提升计算效率。以信贷历史数据关联计算为例，原存储过程需 2 小时，SPL 可压缩至十几分钟 。
- 针对复杂关联，预处理维度表与事实表的关联关系，构建宽表（如按客户维度整合信贷全量信息），跑批时直接基于宽表计算，减少实时关联开销。

### 四、数据质量问题

**问题表现**：跑批过程中暴露数据质量瑕疵，如信贷合同编号重复、金额字段为空、日期格式混乱等，导致跑批任务报错中断，或产出错误报表影响业务决策。例如还款计划跑批因部分合同金额字段为 NULL，计算还款总额时出现异常。
**解决方案**：

 

- 建立数据质量监控体系，在跑批前对输入数据进行校验（如通过 SQL 检查非空、唯一性、格式合规性），发现问题自动触发告警并拦截跑批，推送问题数据至修复队列。
- 上游业务系统加强数据录入校验（如信贷系统前端限制金额字段必填、格式校验），从源头减少脏数据；数仓侧维护数据血缘关系，定位脏数据产生环节，推动问题整改。
- 对历史脏数据，编写清洗脚本批量处理（如填充默认值、修正格式、去重），并将清洗逻辑固化到跑批流程中，持续保障数据质量。

### 五、任务调度与依赖管理问题

**问题表现**：银行信贷数仓跑批任务多（如客户信息同步、信贷产品计算、风险指标加工等），任务间依赖复杂（如风险指标计算依赖客户信息和产品数据），若调度配置错误（如依赖任务未完成就执行下游），会导致跑批失败；或任务失败后未及时感知，影响整体数仓产出。
**解决方案**：

 

- 使用专业调度工具（如 Apache DolphinScheduler、Airflow ），可视化配置任务依赖关系，设置清晰的上下游依赖规则（如 “客户信息同步完成后，才执行风险指标计算” ），自动按依赖顺序调度。
- 配置完善的告警机制，任务失败、超时、延迟启动时，通过邮件、即时通讯工具（如企业微信、飞书）推送告警给运维和业务负责人，第一时间介入处理。
- 对关键任务（如信贷核心指标跑批），设置重试机制（如失败后自动重试 2 - 3 次），并记录详细日志（包括 SQL 执行过程、数据输入输出），方便快速定位故障原因。

# 九.Spark

### **一、Spark vs MapReduce：核心区别对比**

**1. 操作层面：API 复杂度**

- Spark：提供 SQL、DataFrame、RDD 等高层 API，代码像写 Python 一样简洁。

  比如过滤 + 分组统计逾期率：

  python

  ```python
  df.filter("overdue_days > 90").groupBy("product_type").avg("amount")  
  ```

- **MapReduce**：需手动编写`map()`和`reduce()`函数，还要处理数据分区、排序，代码量是 Spark 的 3 倍。

**2. 底层原理：内存计算 vs 磁盘 IO**

- **Spark**：基于 DAG（有向无环图）调度，将任务分解为多个 stage，中间结果存内存，适合迭代计算。
  比如风控模型要跑 100 次迭代，Spark 只需读 1 次数据，MapReduce 要读写 100 次磁盘。
- **MapReduce**：每轮计算都要读写 HDFS， shuffle 阶段开销大（数据排序、网络传输），适合一次性批处理。

**3. 适用场景：实时 / 复杂计算 vs 稳定批处理**

| **场景**              | **Spark**                        | **MapReduce**           |
| --------------------- | -------------------------------- | ----------------------- |
| 实时反欺诈            | 秒级响应（Structured Streaming） | 无法满足实时性          |
| 风控模型迭代训练      | 快 100 倍（内存计算）            | 适合离线批处理          |
| 复杂 SQL（多表 join） | 优化器自动处理（Catalyst）       | 需手动调优 shuffle 参数 |
| 历史数据归档          | 没必要                           | 稳定可靠                |

**4. 计算性能：Spark 碾压，但有前提**

- **Spark**：内存充足时，比 MapReduce 快 10-100 倍。
  例如计算 10 亿条交易记录的 M3 + 逾期率，Spark 5 分钟完成，MapReduce 要 2 小时。
- **MapReduce**：数据量超内存时，性能更稳定（Spark 可能 OOM（内存溢出））。

### **二、对 Spark 的理解**

**1. 核心优势：快 + 灵活 + 一站式**

- **快**：DAG 调度 + 内存计算，比如算客户 36 个月的还款记录，Spark 比 MapReduce 少大量的磁盘 IO。
- **灵活**：SQL、流处理、机器学习、图计算一把抓。
  例如实时反欺诈（Streaming）+ 批量风险评分（SQL）+ 客户关系网络分析（GraphX）。
- **生态完整**：直接集成 Hive、Kafka、MLlib，无需额外开发。

**2. 信贷场景的典型应用**

- **实时风控**：用 Structured Streaming 消费交易流，1 秒内计算 30 + 风险指标（如异地大额交易）。
- **批量评分卡**：从 Hive 读 1 亿条客户数据，用 Spark SQL 做特征工程，MLlib 训练逻辑回归模型。
- **复杂关联分析**：用 GraphX 构建客户关系图，发现隐藏风险（如 “A 的联系人里有 5 个失信用户”）。

### **三、Spark 的优缺点**

**优点**：

- 开发效率高：SQL 和 Python API 降低门槛，分析师也能写复杂计算。
- 容错性强：RDD 有 Lineage 机制，部分节点挂掉可自动重算。
- 资源利用率高：动态分配 Executor，比 MapReduce 更省集群资源。

**缺点**：

- **内存依赖大**：数据超内存时性能暴跌，需配置合理的内存分块（如`spark.memory.fraction`）。
- **浮点精度问题**：直接用 Double 类型会有误差（如 0.1+0.2≠0.3），金融场景需用 Decimal。
- **调试困难**：UI 界面只能看宏观指标，细粒度问题（如数据倾斜）需结合代码分析。

### **四、Spark 优化：信贷项目实战经验**

**1. 数据倾斜优化**

- 现象：某 Executor 处理的数据量远超其他，导致整体任务卡住。
- 解决方案：
  - 加盐：对倾斜的 key 加随机前缀，分散到多个 task。
  - 两阶段聚合：先局部聚合，再全局聚合。
    例如统计热门产品的逾期率，对产品 ID 加盐后再 groupBy。

**2. Shuffle 调优**

- 参数配置：

  properties

  ```properties
  spark.shuffle.file.buffer=64k  # 增大shuffle写缓冲区  
  spark.reducer.maxSizeInFlight=96m  # 增大shuffle读缓冲区  
  ```

- 避免：尽量用`map-side`聚合（如`reduceByKey`代替`groupByKey`）。

**3. 内存管理**

- 堆外内存：启用`spark.memory.offHeap.enabled=true`，避免 OOM（内存溢出）。
- 广播大表：小表（如地区码表）用`broadcast()`缓存到每个 Executor。

**4. SQL 优化**

- 自动广播：设置`spark.sql.autoBroadcastJoinThreshold=10MB`，小表自动广播。
- 谓词下推：确保过滤条件尽早执行，减少数据传输。

### 五、根据实际情况选择MapReduce还是Spark

1. **实时性要求**：
   - 秒级响应 → Spark Streaming/Structured Streaming
   - 分钟级 / T+1 → MapReduce/Hive
2. **计算复杂度**：
   - 迭代计算（如机器学习）→ Spark
   - 简单聚合（如统计总行数）→ MapReduce
3. **数据量**：
   - 超集群内存 → MapReduce（可控磁盘 IO）
   - 内存可容纳 → Spark

**我们项目的选择**：

- 实时反欺诈、复杂评分卡用 Spark（快 + 灵活）。
- 历史数据归档、固定报表用 MapReduce（稳定 + 省资源）。

### **六、总结：用业务价值说话**

在信贷数仓项目中，Spark 让我们：

- **效率提升**：报表生成从 4 小时缩短到 20 分钟，分析师每天节省 3 小时。
- **风险早发现**：实时反欺诈拦截成功率提升 30%，挽回损失超千万。
- **成本降低**：相同计算任务，Spark 集群资源需求比 MapReduce 少 50%。

# 十.BI

## 1、BI 工具在银行信贷离线数仓中的核心作用

银行信贷离线数仓主要存储历史信贷数据（如贷款申请、还款记录、客户征信等），而 BI 工具在此场景下主要实现**数据价值挖掘、业务洞察与决策支持**，具体包括：

```
- 整合多源异构信贷数据（核心系统、征信平台、第三方数据等）
- 构建信贷业务分析模型（风险评估、客户分层、逾期预测等）
- 生成动态报表与可视化看板，支持管理层决策
- 实现信贷全流程（贷前、贷中、贷后）的数据监控与分析

```

## 2.BI 工具的主要操作步骤及说明

### 2.1 数据接入与整合

操作内容：从离线数仓（如 Hive、Teradata）抽取信贷相关数据，清洗并标准化格式
工具能力：通过 ODBC/JDBC 接口连接数仓，使用 ETL 模块处理缺失值、异常值
技术要点：
关联客户基本信息、贷款合同信息、还款流水等多维度数据
统一时间维度（如还款日、逾期日）的格式转换

### 2.2 数据建模与维度设计

操作内容：构建星型 / 雪花型模型，定义分析维度（时间、地区、客户类型等）
工具能力：使用内置建模工具（如 Tableau Prep、Power BI Desktop）设计数据关系

典型维度示例

| 维度类型 | 具体维度值举例                  |
| -------- | ------------------------------- |
| 时间维度 | 年月、季度、还款日周期          |
| 客户维度 | 年龄区间、职业类型、信用评级    |
| 产品维度 | 贷款类型（房贷 / 消费贷）、期限 |
| 机构维度 | 分行、支行、客户经理            |

### 2.3 指标体系构建与计算

操作内容：定义信贷核心指标，通过公式或内置函数计算
工具能力：使用 DAX/MDX 语言编写计算字段，支持复杂指标嵌套计算
核心指标示例：
逾期率 = 逾期贷款余额 / 总贷款余额 ×100%
不良贷款迁徙率 =（本期新发生不良贷款 / 上期正常贷款余额）×100%
贷款集中度 = 单一客户贷款余额 / 资本净额 ×100%

### 2.4 可视化报表与看板开发

操作内容：设计交互式报表，支持钻取、筛选、联动分析
工具能力：使用图表组件（折线图、热力图、桑基图）展示数据关系
报表类型：
固定式报表：月度信贷资产质量报告
动态看板：实时贷款余额监控仪表盘
自助分析报表：支持业务人员自定义筛选条件

### 2.5 分析与决策支持

操作内容：通过数据挖掘模型输出业务建议，支持自动化预警
工具能力：集成机器学习算法（如随机森林、逻辑回归）
决策支持方式：
异常交易自动标记（如大额贷款集中到期）
客户风险等级自动更新
贷款政策效果模拟分析

### 2.6 权限管理与数据安全

操作内容：按岗位角色分配数据查看权限，控制敏感信息展示
工具能力：基于行级权限（RLS）控制数据访问范围
安全措施：
脱敏处理（身份证号、银行卡号部分隐藏）
操作日志审计（记录报表访问、数据导出行为）

## 3.具体应用例子

### 3.1 贷前：客户信用评分与贷款审批效率分析

场景：分析不同信用评分客户的贷款通过率与违约率
BI 工具操作：
从数仓提取近 1 年贷款申请数据，关联征信评分
按评分区间（如 300-500、500-700）分组，计算通过率
用柱状图对比不同评分组的逾期率，识别高风险评分区间
价值：优化审批策略，对低评分客户自动拒绝，提升审批效率 30%

### 3.2 贷中：贷款资金流向监控

场景：监控企业贷款资金是否流入禁止领域（如房地产、股市）
BI 工具操作：
抽取贷款发放与资金流水数据，识别交易对手方
建立禁止行业关键词库（如 "房地产开发"、"证券投资"）
用文本分析标记可疑交易，生成预警报表
价值：及时发现资金挪用风险，降低合规处罚概率

### 3.3 贷后：逾期贷款催收策略优化

场景：分析不同逾期天数客户的回款率，制定差异化催收方案
BI 工具操作：
按逾期天数（1-30 天、31-90 天、90 天以上）分组
计算各组电话催收、上门催收、法律诉讼的回款效率
用热力图展示 "逾期天数 × 催收方式" 的回款率矩阵
价值：对 90 天以上逾期客户优先采用法律手段，回款率提升 25%

### 3.4 资产组合：信贷风险集中度分析

场景：评估行业、地区、客户类型的风险集中程度
BI 工具操作：
按行业维度统计贷款余额占比
计算各行业不良贷款率与 GDP 增速的相关性
用气泡图展示 "行业贷款占比 × 不良率 × 经济敏感度"
价值：识别高风险行业（如钢铁、煤炭），动态调整行业限额

## 4.常用 BI 工具在信贷场景的应用特点

| 工具名称      | 核心优势                                | 信贷场景典型应用                       |
| ------------- | --------------------------------------- | -------------------------------------- |
| Tableau       | 交互式可视化能力强，支持复杂图表        | 贷后风险预警看板、资金流向地图         |
| Power BI      | 与 Excel 集成度高，适合业务人员自助分析 | 贷款审批效率周报、客户分层报表         |
| QlikView      | 关联分析能力突出，支持任意维度下钻      | 逾期客户特征挖掘、贷款产品交叉销售分析 |
| MicroStrategy | 企业级报表与权限管理完善                | 月度信贷资产质量报告、监管报送报表     |

## 5.常用BI工具及其区别

| 工具名称 | FineBI                                                       | Tableau                                                      | Power BI                                                     | Qlik Sense                                                   | 亿信 WonderBI                                                |
| -------- | ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ |
| 开发者   | 帆软公司                                                     | Tableau 公司                                                 | 微软                                                         | Qlik 公司                                                    | 亿信华辰                                                     |
| 价格     | 整体打包价格较高，但性能和功能强大                           | 价格较贵                                                     | 价格相对便宜，对于注重性价比的公司是不错选择                 | 未提及                                                       | 未提及                                                       |
| 数据处理 | 数据处理快，可实时更新，能在数十亿秒内显示数据。支持数据直连和抽取，提供 SQL 和 ETL 操作方式，可进行数据处理、转换和清洗，支持自助数据集创建 | 主要以 SQL 为基础进行数据处理，数据抓取功能相对较弱，增量更新麻烦，数据源数据删除时需重新导入数据 | 内置强大的数据链接功能，但数据源接口相对 Tableau 和 FineBI 较少，不支持部分国内企业常用数据源，不支持不同来源数据的实时整合建模 | 可连接任何 SQL 数据库，基于内存关联数据索引引擎，内建 ETL 引擎可进行数据提取、转换、加载和基本清洗 | 在数据处理级别，通过点击操作可进行删除重复行、空替换、数据裁剪、数据脱敏、类型转换等操作 |
| 可视化   | 通过简单拖拽就能制作出丰富的数据可视化信息，能可视化地进行数据钻取、切片和旋转等多维分析操作，提供多种图表类型，包括表格、柱状图、折线图、饼图等 | 可视化功能强大，拥有丰富的可视化类型库，如文字云、气泡图、树图等，仪表板灵活，高度自定义 | 可视化能力相对 Tableau 有限，内置图表种类较少，部分常用图表类型不支持 | 对可视化有大量控制，展示样式多样，用户可自定义可视化效果及仪表板外观，但可视化呈现方面不如 Tableau | 系统自动匹配最合适的图形显示数据库数据，帮助用户初步了解数据规律，图表类型丰富，所有图表无需任何设置即可联动，也可选择部分图表参与联动钻取 |
| 学习难度 | 上手快，基本无代码操作，看 10 分钟教学视频可掌握基本操作，有丰富的帮助文档资源和本土化服务团队提供专业技术支持 | 学习难度较大，官方提供丰富学习资源，但本土化服务不足，主要依赖代理商 | 需要 Excel 基础，学习难度相对较大，相关学习资料不如 Tableau 全面，部分未完全汉化 | 学习难度介于 Tableau 和 Power BI 之间，不如 Tableau 易于学习，构建报表有一定门槛，要求用户具备较高开发技能，熟悉 SQL 语言和 QlikView 专有脚本语言 | 学习成本低，整个过程无需编写表达式，支持一键选择统计方法     |
| 适用场景 | 适用于企业数据化管理和可视化，提供移动端、PAD 端和大屏等多种终端支持，集成大数据组件，实现大数据展示，适合国内中小型企业以及具有合理预算的企业 | 适用于专业的数据分析师，在数据建模和高级计算方面表现出色，其丰富的图表类型和计算分析能力为专业数据探索提供很大支持 | 适合有一定专业基础的用户，可用于商业智能和分析需求，但企业级服务尚未十分成熟，对国内企业选型需慎重考虑 | 适合思路清晰、一开始就知道如何进行数据分析展现的情况，为不同行业和规模的业务提供广泛应用可能性 | 适合企业中不同角色用户进行数据分析，可帮助快速了解数据规律并进行二次分析 |

# 十一.Java

    ##  1.用Java完成 CSV / JSON 文件读取与预处理
    
    ### 1.1 CSV 文件读取与预处理 

```
清洗字段（去空格、统一大小写）
跳过表头
写入到新的文件
```

###  1.2 JSON 文件读取与预处理 

```
每行一个 JSON 对象（简化 JSON Lines 格式）
提取特定字段（如 name、age）
清洗字段（大写、格式标准化）
写入新的 JSON Lines 文件（仍是一行一个对象）
```

   #### 1.2.1 java代码实现

```java
// CSV + JSON 文件读取与预处理（带注释）
import java.io.*;
import java.util.*;

public class DataCleaner {

    public static void main(String[] args) {
        cleanCsvFile("data.csv", "cleaned_data.csv");
        cleanJsonFile("data.json", "cleaned_data.json");
    }

    // ✅ CSV 文件清洗：字段 trim + toUpperCase
    public static void cleanCsvFile(String inputPath, String outputPath) {
        try (
            BufferedReader reader = new BufferedReader(new FileReader(inputPath));
            BufferedWriter writer = new BufferedWriter(new FileWriter(outputPath))
        ) {
            String line;
            boolean isHeader = true;
            while ((line = reader.readLine()) != null) {
                if (isHeader) {
                    writer.write(line); // 写入表头
                    writer.newLine();
                    isHeader = false;
                    continue;
                }

                String[] fields = line.split(",");
                List<String> cleaned = new ArrayList<>();

                for (String field : fields) {
                    cleaned.add(field.trim().toUpperCase());
                }

                writer.write(String.join(",", cleaned));
                writer.newLine();
            }
            System.out.println("CSV 文件清洗完成: " + outputPath);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    // ✅ JSON 行文件清洗：提取字段、清洗值
    public static void cleanJsonFile(String inputPath, String outputPath) {
        try (
            BufferedReader reader = new BufferedReader(new FileReader(inputPath));
            BufferedWriter writer = new BufferedWriter(new FileWriter(outputPath))
        ) {
            String line;
            while ((line = reader.readLine()) != null) {
                // 只简单提取 name 和 age 字段（模拟处理）
                String name = extractJsonValue(line, "name").toUpperCase();
                String age = extractJsonValue(line, "age");

                // 构造新 JSON 格式（标准化）
                String cleanedJson = String.format("{\"name\": \"%s\", \"age\": %s}", name, age);
                writer.write(cleanedJson);
                writer.newLine();
            }
            System.out.println("JSON 文件清洗完成: " + outputPath);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    // 简单提取 JSON 字段值：仅适用于 "key": "value" 格式，无嵌套
    public static String extractJsonValue(String json, String key) {
        try {
            String[] parts = json.split(",");
            for (String part : parts) {
                if (part.contains("\"" + key + "\"")) {
                    return part.split(":")[1].replaceAll("[\"{} ]", "").trim();
                }
            }
        } catch (Exception e) {
            return "";
        }
        return "";
    }
}
```

### 1.3 java 校验身份证号码（长度+出生日期合理性）+脱敏处理 

```
面试参考表述示例：
> 在数仓客户主题开发中，我们会处理到大量用户身份证数据，涉及**数据校验与隐私保护**。所以这边独立用 Java 实现过一套**身份证号码校验与脱敏处理模块**，没有用到其他的JDK，

我记得做了一些**长度与格式校验**：首先校验身份证号是否为 18 位，且前 17 位为数字，末位允许为数字或 X（用正则实现的）；

还对**出生日期的合法性做了校验**：提取身份证中第7-14位的出生日期字段，并判断年、月、日是否在合理范围（如年份必须在 1900，到当前年份 之间，月份为 1~12之间；

也做了 **脱敏处理**：将身份证中间8位打码，仅保留前6位（地区码）和后4位（序列号+校验码），例如：`110105********6874`；

**行政区划提取功能**也做了，方便与客户系统里的户籍地址数据做二次备份：支持通过身份证前6位匹配到省、市、区名称，采用行政区码映射表，支持外部加载映射文件，便于维护和扩展。例如“110105”映射为“北京市朝阳区”；

然后按行清洗处理后的数据输出到新的文件中，是按`原身份证 | 出生日期| 归属地 | 脱敏后结果`的格式输出到新csv文件中 ，若校验失败则标记为 `INVALID`；

5. 该模块适用于用户数据清洗前置步骤，可嵌入到完整的 Java ETL 任务或 Flink/Spark 前置预处理链中。

整体实现不依赖第三方库，保证轻量稳定，也利于跨平台部署。我也预留了接口以支持后续的正则优化或地区码解析（可提取省份信息等）。
```

#### 1.3.1 java代码实现

```java
// 身份证校验 + 出生日期提取 + 脱敏处理 + 省市区提取（映射表从文件加载）
import java.io.*;
import java.util.*;

public class IDCardProcessor {

    private static final Map<String, String> regionMap = new HashMap<>();

    public static void main(String[] args) {
        String inputFile = "id_input.txt";
        String outputFile = "id_output_cleaned.txt";
        String regionFile = "region_code_mapping.txt"; // 示例文件名，格式：代码\t省市区名

        loadRegionMap(regionFile);
        processIdCards(inputFile, outputFile);
    }

    // 从文件中加载地区码映射表（格式：代码\t地区名）
    public static void loadRegionMap(String filePath) {
        try (BufferedReader reader = new BufferedReader(new FileReader(filePath))) {
            String line;
            while ((line = reader.readLine()) != null) {
                String[] parts = line.split("\t");
                if (parts.length == 2) {
                    regionMap.put(parts[0].trim(), parts[1].trim());
                }
            }
            System.out.println("地区码映射表加载完成，共加载: " + regionMap.size() + " 条");
        } catch (IOException e) {
            System.out.println("无法加载地区码文件: " + filePath);
            e.printStackTrace();
        }
    }

    public static void processIdCards(String inputPath, String outputPath) {
        try (
            BufferedReader reader = new BufferedReader(new FileReader(inputPath));
            BufferedWriter writer = new BufferedWriter(new FileWriter(outputPath))
        ) {
            String idCard;
            while ((idCard = reader.readLine()) != null) {
                idCard = idCard.trim();
                if (idCard.isEmpty()) continue;

                if (isValidIdCard(idCard)) {
                    String birth = extractBirthDate(idCard);
                    String masked = maskIdCard(idCard);
                    String region = extractRegion(idCard);
                    writer.write(String.format("%s | %s | %s | %s", idCard, birth, masked, region));
                } else {
                    writer.write(String.format("%s | INVALID", idCard));
                }
                writer.newLine();
            }
            System.out.println("身份证清洗处理完成，输出文件: " + outputPath);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    public static boolean isValidIdCard(String idCard) {
        if (idCard.length() != 18 || !idCard.matches("\\d{17}[\\dXx]")) {
            return false;
        }
        String birth = idCard.substring(6, 14);
        try {
            int year = Integer.parseInt(birth.substring(0, 4));
            int month = Integer.parseInt(birth.substring(4, 6));
            int day = Integer.parseInt(birth.substring(6, 8));
            if (year < 1900 || year > 2025) return false;
            if (month < 1 || month > 12) return false;
            if (day < 1 || day > 31) return false;
        } catch (Exception e) {
            return false;
        }
        return true;
    }

    public static String extractBirthDate(String idCard) {
        String birth = idCard.substring(6, 14);
        return birth.substring(0, 4) + "-" + birth.substring(4, 6) + "-" + birth.substring(6, 8);
    }

    public static String maskIdCard(String idCard) {
        return idCard.substring(0, 6) + "********" + idCard.substring(14);
    }

    public static String extractRegion(String idCard) {
        String regionCode = idCard.substring(0, 6); // 省市区前6位
        return regionMap.getOrDefault(regionCode, "未知地区");
    }
}
```

# 十二. python

# 1.项目中python的使用举例

✅ 项目里指标校验阶段“我用 过Pandas 加载 Hive 输出的数据文件（CSV），做聚合、比对、空值校验等快速验证。

## 1.1 示例 1：校验指标分组聚合正确性

> “如我在月报指标上线前，常把 Hive 导出的客户交易汇总表（如 CSV）用 Pandas 加载，快速做一次和原 SQL 等价的`groupby('渠道')['交易金额'].sum()`聚合，确保汇总口径正确，避免 SQL 写错或 JOIN 多了重复值。”

---

## 1.2 示例 2：校验空值/脏数据问题

> “上线前我会用`df.isnull().sum()`迅速扫描导出数据，看关键字段是否有空值，比如客户等级、交易时间等字段一旦有缺失，会影响后续分析，能提早发现脏数据问题。”

---

##  1.3 示例 3：验证时间范围是否覆盖完整

> “我做月活跃客户指标时，会把 Hive 导出的明细表拉到本地，用 Pandas 看下`df['日期字段'].min(), df['日期字段'].max()`，确认数据是否覆盖整个月，有没有 ETL 掉数问题。”

---

## 1.4 示例 4：对比两个版本指标是否一致

> “指标改动或逻辑优化后，我会把新旧版本的数据都导出来，用 Pandas 合并后`merge`对比差异，甚至计算`差值/占比`，快速判断是否只是小数精度误差，还是逻辑出现偏差。”

---

## 1.5示例 5：验证标签类输出是否唯一

> “比如我们生成客户的首贷标签，我会用 Pandas 检查是否`df['cust_id'].duplicated().sum()`为 0，确认每个客户只输出一条记录，避免 SQL 没加`ROW_NUMBER()`漏了去重。”

---

这些例子都可以穿插在你实际 Hive 项目叙述中，比如：

> “虽然指标是在 Hive 上跑的，但我习惯用 Pandas 做快速抽样验证，这样能第一时间发现逻辑错误，不必等调度平台报错。”

## 1.6 如何使用python脚本在业务系统和ods层之间进行数据条数,数据质量的监控

###     1.6.1 文字表述

```
该python脚本包括
1.配置管理模块(主要是数据库连接(业务系统数据库配置(包括端口号,ip地址,用户名,密码等),ODS层数据库配置,需要核对的表配置,告警阈值配置),对应的库和表名)
     如果涉及到业务系统数据库用户名和密码的泄露风险,可以将敏感信息存储在操作系统环境变量中，代码通过os.environ获取，避免硬编码。

2.数据库连接模块(主要包括连接业务系统数据库和连接ODS层数据库)

3.数据核对核心模块(主要包括核对表行数,计算差异率,核对字段一致性,处理Null值等)

4.主程序与告警模块(发送告警邮件,数据核对任务,数据核对任务信息打印)
```

###      1.6.2 代码举例

```python
#（1）配置管理模块
# config.py
config = {
    "business_db": {  # 业务系统数据库配置
        "host": "192.168.1.1",
        "port": 3306,
        "user": "root",
        "password": "xxx",
        "database": "business_db"
    },
    "ods_db": {  # ODS层数据库配置
        "host": "192.168.1.2",
        "port": 10000,
        "user": "hive",
        "password": "xxx",
        "database": "ods_db"
    },
    "check_tables": [  # 需要核对的表配置
        {
            "table_name": "t_order",  # 表名
            "primary_key": "order_id",  # 主键
            "check_fields": ["order_amount", "status", "create_time"],  # 需要核对的字段
            "time_field": "create_time",  # 用于增量核对的时间字段
            "check_type": "daily"  # 核对类型：daily（每日全量）/incremental（增量）
        }
    ],
    "alert_threshold": {  # 告警阈值配置
        "count_diff_rate": 0.01,  # 行数差异率超过1%告警
        "field_diff_rate": 0.001  # 字段差异率超过0.1%告警
    }
}

# (2)数据库连接模块
# db_connection.py
import pymysql
from pyhive import hive

def get_business_db_conn():
    """连接业务系统数据库"""
    config = get_config()["business_db"]
    return pymysql.connect(
        host=config["host"],
        port=config["port"],
        user=config["user"],
        password=config["password"],
        database=config["database"]
    )

def get_ods_db_conn():
    """连接ODS层数据库"""
    config = get_config()["ods_db"]
    return hive.connect(
        host=config["host"],
        port=config["port"],
        username=config["user"],
        password=config["password"],
        database=config["database"]
    )
    
 # （3）数据核对核心模块
 # data_checker.py
import pandas as pd
from db_connection import get_business_db_conn, get_ods_db_conn
from config import config

def check_table_count(table_config):
    """核对表行数"""
    table_name = table_config["table_name"]
    time_field = table_config.get("time_field")
    check_type = table_config.get("check_type", "daily")
    
    # 构建SQL查询
    if check_type == "incremental" and time_field:
        # 增量核对（如核对昨天的数据）
        sql_business = f"SELECT COUNT(*) FROM {table_name} WHERE DATE({time_field}) = CURDATE() - INTERVAL 1 DAY"
        sql_ods = f"SELECT COUNT(*) FROM ods_{table_name} WHERE DATE({time_field}) = CURDATE() - INTERVAL 1 DAY"
    else:
        # 全量核对
        sql_business = f"SELECT COUNT(*) FROM {table_name}"
        sql_ods = f"SELECT COUNT(*) FROM ods_{table_name}"
    
    # 执行查询
    with get_business_db_conn() as conn:
        business_count = pd.read_sql(sql_business, conn).iloc[0, 0]
    
    with get_ods_db_conn() as conn:
        ods_count = pd.read_sql(sql_ods, conn).iloc[0, 0]
    
    # 计算差异率
    diff_rate = abs(business_count - ods_count) / business_count if business_count > 0 else 1.0
    
    return {
        "table_name": table_name,
        "business_count": business_count,
        "ods_count": ods_count,
        "diff_rate": diff_rate,
        "is_pass": diff_rate <= config["alert_threshold"]["count_diff_rate"]
    }

def check_field_consistency(table_config):
    """核对字段一致性"""
    table_name = table_config["table_name"]
    primary_key = table_config["primary_key"]
    check_fields = table_config["check_fields"]
    time_field = table_config.get("time_field")
    check_type = table_config.get("check_type", "daily")
    
    # 构建SQL查询
    fields_str = ", ".join([primary_key] + check_fields)
    if check_type == "incremental" and time_field:
        # 增量核对
        sql_business = f"SELECT {fields_str} FROM {table_name} WHERE DATE({time_field}) = CURDATE() - INTERVAL 1 DAY"
        sql_ods = f"SELECT {fields_str} FROM ods_{table_name} WHERE DATE({time_field}) = CURDATE() - INTERVAL 1 DAY"
    else:
        # 全量核对（抽样1000条，避免数据量过大）
        sql_business = f"SELECT {fields_str} FROM {table_name} LIMIT 1000"
        sql_ods = f"SELECT {fields_str} FROM ods_{table_name} LIMIT 1000"
    
    # 获取数据
    with get_business_db_conn() as conn:
        df_business = pd.read_sql(sql_business, conn)
    
    with get_ods_db_conn() as conn:
        df_ods = pd.read_sql(sql_ods, conn)
    
    # 以主键为索引进行比对
    df_business.set_index(primary_key, inplace=True)
    df_ods.set_index(primary_key, inplace=True)
    
    # 字段比对结果
    field_results = {}
    all_pass = True
    
    for field in check_fields:
        # 处理NaN值
        compare_result = df_business[field].fillna('nan') == df_ods[field].fillna('nan')
        diff_count = (~compare_result).sum()
        diff_rate = diff_count / len(compare_result) if len(compare_result) > 0 else 1.0
        
        field_results[field] = {
            "diff_count": diff_count,
            "diff_rate": diff_rate,
            "is_pass": diff_rate <= config["alert_threshold"]["field_diff_rate"]
        }
        
        if not field_results[field]["is_pass"]:
            all_pass = False
    
    return {
        "table_name": table_name,
        "field_results": field_results,
        "is_pass": all_pass
    }
    
 # (4) 主程序与告警模块
 # main.py
import logging
from data_checker import check_table_count, check_field_consistency
from config import config
import smtplib
from email.mime.text import MIMEText

def send_alert(message):
    """发送告警邮件"""
    sender = "alert@example.com"
    receivers = ["dba@example.com", "data_engineer@example.com"]
    
    msg = MIMEText(message, 'plain', 'utf-8')
    msg['Subject'] = "数据核对异常告警"
    msg['From'] = sender
    msg['To'] = ",".join(receivers)
    
    try:
        smtp_obj = smtplib.SMTP('smtp.example.com', 25)
        smtp_obj.sendmail(sender, receivers, msg.as_string())
        logging.info("告警邮件发送成功")
    except Exception as e:
        logging.error(f"告警邮件发送失败: {e}")

def main():
    """主程序入口"""
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    logging.info("开始数据核对任务...")
    alert_messages = []
    
    for table_config in config["check_tables"]:
        table_name = table_config["table_name"]
        logging.info(f"开始核对表: {table_name}")
        
        # 行数核对
        count_result = check_table_count(table_config)
        logging.info(f"行数核对结果: 业务系统={count_result['business_count']}, ODS={count_result['ods_count']}, 差异率={count_result['diff_rate']:.2%}")
        
        if not count_result["is_pass"]:
            alert_msg = f"表 {table_name} 行数差异异常！业务系统:{count_result['business_count']}, ODS:{count_result['ods_count']}, 差异率:{count_result['diff_rate']:.2%}"
            logging.error(alert_msg)
            alert_messages.append(alert_msg)
        
        # 字段核对
        field_result = check_field_consistency(table_config)
        logging.info(f"字段核对结果: {field_result['field_results']}")
        
        for field, result in field_result["field_results"].items():
            if not result["is_pass"]:
                alert_msg = f"表 {table_name} 字段 {field} 差异异常！差异数:{result['diff_count']}, 差异率:{result['diff_rate']:.2%}"
                logging.error(alert_msg)
                alert_messages.append(alert_msg)
    
    # 发送告警
    if alert_messages:
        alert_content = "\n\n".join(alert_messages)
        send_alert(alert_content)
        logging.warning(f"本次核对发现 {len(alert_messages)} 个异常，已发送告警")
    else:
        logging.info("所有核对项均通过检查")

if __name__ == "__main__":
    main()
    
# 数据库用户名和密码敏感信息保护
# 将敏感信息存储在操作系统环境变量中，代码通过os.environ获取，避免硬编码。
# 配置文件加载示例
import os
from dotenv import load_dotenv

# 加载.env文件中的环境变量
load_dotenv()

DATABASE_CONFIG = {
    "business_db": {
        "host": os.environ.get("BUSINESS_DB_HOST"),
        "port": os.environ.get("BUSINESS_DB_PORT"),
        "user": os.environ.get("BUSINESS_DB_USER"),
        "password": os.environ.get("BUSINESS_DB_PASSWORD"),
        "database": os.environ.get("BUSINESS_DB_NAME")
    },
    "ods_db": {
        "host": os.environ.get("ODS_DB_HOST"),
        "port": os.environ.get("ODS_DB_PORT"),
        "user": os.environ.get("ODS_DB_USER"),
        "password": os.environ.get("ODS_DB_PASSWORD"),
        "database": os.environ.get("ODS_DB_NAME")
    }
}

```

# 2.python常用的开发框架

### **一、Web 开发框架**

| **框架**    | **特点**                            | **典型场景**                   | **学习资源**                                   |
| ----------- | ----------------------------------- | ------------------------------ | ---------------------------------------------- |
| **Django**  | 全能型框架，内置 ORM、Admin、缓存等 | 企业级应用、CMS 系统、电商平台 | [官方文档](https://www.djangoproject.com/)     |
| **Flask**   | 轻量级微框架，依赖扩展实现功能      | API 开发、小型网站、快速原型   | [官方文档](https://flask.palletsprojects.com/) |
| **FastAPI** | 高性能，基于 Python 类型提示        | RESTful API、微服务            | [官方文档](https://fastapi.tiangolo.com/)      |
| **Tornado** | 异步非阻塞 I/O，适合实时 Web 应用   | WebSocket 服务、长连接应用     | [官方文档](https://www.tornadoweb.org/)        |

### **二、数据科学与机器学习**

| **框架**         | **特点**                       | **典型场景**           | **学习资源**                            |
| ---------------- | ------------------------------ | ---------------------- | --------------------------------------- |
| **NumPy**        | 多维数组运算、线性代数基础库   | 数值计算、深度学习基础 | [官方文档](https://numpy.org/)          |
| **Pandas**       | 数据处理、清洗、分析           | 数据分析、ETL 流程     | [官方文档](https://pandas.pydata.org/)  |
| **Scikit-learn** | 机器学习算法库（分类、回归等） | 传统机器学习任务       | [官方文档](https://scikit-learn.org/)   |
| **TensorFlow**   | 深度学习框架，支持分布式训练   | 图像识别、自然语言处理 | [官方文档](https://www.tensorflow.org/) |
| **PyTorch**      | 动态计算图，适合研究和快速迭代 | 学术研究、自然语言处理 | [官方文档](https://pytorch.org/)        |

### **三、自动化测试框架**

| **框架**     | **特点**                       | **典型场景**       | **学习资源**                                                |
| ------------ | ------------------------------ | ------------------ | ----------------------------------------------------------- |
| **Pytest**   | 功能丰富，支持参数化、并行测试 | 单元测试、集成测试 | [官方文档](https://docs.pytest.org/)                        |
| **Unittest** | Python 内置标准库，适合初学者  | 中小型项目单元测试 | [官方文档](https://docs.python.org/3/library/unittest.html) |
| **Selenium** | Web 自动化测试，模拟浏览器操作 | UI 测试、爬虫辅助  | [官方文档](https://www.selenium.dev/documentation/)         |

### **四、爬虫框架**

| **框架**          | **特点**                                  | **典型场景**                   | **学习资源**                                               |
| ----------------- | ----------------------------------------- | ------------------------------ | ---------------------------------------------------------- |
| **Scrapy**        | 高效、可扩展的爬虫框架                    | 大规模数据采集、结构化数据提取 | [官方文档](https://scrapy.org/)                            |
| **Requests**      | 简单 HTTP 请求库，常与 BeautifulSoup 结合 | 轻量级爬虫、API 调用           | [官方文档](https://requests.readthedocs.io/)               |
| **BeautifulSoup** | HTML/XML 解析库                           | 网页内容提取、数据清洗         | [官方文档](https://www.crummy.com/software/BeautifulSoup/) |

### **五、异步编程框架**

| **框架**    | **特点**                          | **典型场景**         | **学习资源**                                               |
| ----------- | --------------------------------- | -------------------- | ---------------------------------------------------------- |
| **asyncio** | Python 标准库，基于协程的异步 I/O | 高并发网络编程、爬虫 | [官方文档](https://docs.python.org/3/library/asyncio.html) |
| **FastAPI** | 原生支持 async/await，高性能 API  | 高并发 API 服务      | [官方文档](https://fastapi.tiangolo.com/)                  |
| **Sanic**   | 基于 asyncio 的高性能 Web 框架    | 微服务、实时数据处理 | [官方文档](https://sanic.dev/)                             |

### **六、微服务框架**

| **框架**    | **特点**                   | **典型场景**           | **学习资源**                                   |
| ----------- | -------------------------- | ---------------------- | ---------------------------------------------- |
| **FastAPI** | 高性能、内置依赖注入       | RESTful API 微服务     | [官方文档](https://fastapi.tiangolo.com/)      |
| **Nameko**  | 专注于 RPC 和服务间通信    | 分布式系统、微服务架构 | [官方文档](https://nameko.readthedocs.io/)     |
| **Flask**   | 轻量级，适合快速搭建微服务 | 小型微服务、API 网关   | [官方文档](https://flask.palletsprojects.com/) |

### **七、选择建议**

1. **Web 开发**：
   - 初学者：Flask
   - 企业级：Django
   - 高性能 API：FastAPI/Tornado
2. **数据科学**：
   - 数据分析：Pandas + NumPy
   - 机器学习：Scikit-learn
   - 深度学习：TensorFlow/PyTorch
3. **自动化测试**：
   - 单元测试：Pytest
   - Web 测试：Selenium
4. **异步编程**：
   - 基础：asyncio
   - Web 应用：FastAPI/Sanic
5. **微服务**：
   - HTTP API：FastAPI/Sanic
   - 服务间通信：Nameko

 

根据具体需求选择合适的框架，也可组合使用（如 Flask + Pandas 构建数据 API）。

# 十三.调度相关

## 1.Azkaban

  ### 1.1 Azkaban是什么?适用于哪些场景？ 

```
Azkaban 是开源的批量作业调度器
它一个Web + Executor 架构的作业调度系统 
```

 ###  1.2 Azkaban 的核心组件和架构有哪些？  

```
主要有 Azkaban Web Server（前端与调度）、Azkaban Executor Server（任务实际执行）、数据库（存储任务流、执行历史等信息）、Azkaban Scheduler（任务调度和依赖处理）。
```

###  1.3 Azkaban 的作业（Job）和工作流（Flow）是什么关系？ 

```
Job 是最小的执行单元，可以是 shell、Java、Hive、Spark 等。多个 Job 按依赖关系组合成一个 Flow（DAG 结构），Flow 负责整体调度。
```

###  1.4 如何配置 Azkaban 的 Job 文件？常用字段有哪些？ 

```
每个 Job 文件为 .job 后缀，格式为键值对。常用字段有 type（任务类型），command（执行命令），dependencies（依赖的 job），classpath，retries 等。
```

###  1.5 Azkaban 如何实现任务依赖？依赖配置有什么要注意的？

```
通过每个 job 文件的 `dependencies` 字段指定前置 job。需要保证依赖无环，形成合法的 DAG。
```

###  1.6 Azkaban 支持哪些类型的任务？举例说明。

```
支持 Command（Shell）、Java、Spark、Hive、Python、Flow、Pig、MapReduce 等。例如 Spark 作业可通过 SparkJob 插件，Shell 脚本用 Command 类型。
```

### 1.7 如何在 Azkaban 中实现参数传递？ 

```
可以在 job 文件中通过参数传递（如 command 行带参数），也可以在提交 Flow 时通过 Web UI/接口传递全局参数。
```

### 1.8 Azkaban 调度失败时如何重试与告警？ 

```
可配置 retries 和 retry.backoff 控制自动重试，Azkaban 支持邮件告警和自定义失败通知（如脚本钩子）。
```

### 1.9 Azkaban 与 Oozie、Airflow 的区别？（补充型） 

```
Azkaban 更偏向批量任务定时调度，配置简单，界面友好。Oozie 强于 Hadoop 集成，Airflow 更灵活、支持多类型任务、Python 编程定义 DAG。
```

### 1.10 实际遇到 Azkaban 作业卡死或失败，排查思路有哪些？ 

```
检查 Web UI 日志、Executor 日志、任务日志，确认资源瓶颈、依赖丢失、权限不足、命令/脚本错误，必要时重跑、调整配置或修复脚本。
```

## 2.银行离线信贷数仓项目 Azkaban 配置示例

下面是一个银行离线信贷数仓项目的 Azkaban 配置示例，展示了多依赖关系在实际工作中的应用。这个示例包含了数据抽取、清洗、特征计算、模型训练和报表生成等典型环节。

### 2.1项目任务结构

该项目包含以下主要任务组：

1. **数据抽取层**：从各业务系统抽取原始数据
2. **ODS 层**：原始数据存储层
3. **DWD 层**：明细数据层
4. **DWS 层**：汇总数据层
5. **ADS 层**：应用数据层
6. **报表与应用**：生成各类信贷报表和支持决策系统

### 2.2配置文件示例

#### 2.2.1 数据抽取层配置（extract 层）

properties

```
# extract/customer_info_extract.job
type=command
command=sqoop import --connect jdbc:mysql://dbserver/customer --table customer_info --target-dir /data/ods/customer_info
name=customer_info_extract
retries=3
retry.backoff=10000

# extract/loan_info_extract.job
type=command
command=sqoop import --connect jdbc:mysql://dbserver/loan --table loan_info --target-dir /data/ods/loan_info
name=loan_info_extract
retries=3
retry.backoff=10000

# extract/repayment_info_extract.job
type=command
command=sqoop import --connect jdbc:mysql://dbserver/repayment --table repayment_info --target-dir /data/ods/repayment_info
name=repayment_info_extract
retries=3
retry.backoff=10000
```

#### 2.2.2 ODS 层到 DWD 层数据清洗（dwd 层）

properties

```
# dwd/dwd_customer_info.job
type=hive
job.type=hive
hive.script=dwd_customer_info.sql
name=dwd_customer_info
description=清洗客户信息
dependsOn=customer_info_extract

# dwd/dwd_loan_info.job
type=hive
job.type=hive
hive.script=dwd_loan_info.sql
name=dwd_loan_info
description=清洗贷款信息
dependsOn=loan_info_extract

# dwd/dwd_repayment_info.job
type=hive
job.type=hive
hive.script=dwd_repayment_info.sql
name=dwd_repayment_info
description=清洗还款信息
dependsOn=repayment_info_extract
```

#### 2.2.3 DWD 层到 DWS 层汇总（dws 层）

properties

```
# dws/dws_customer_daily.job
type=hive
job.type=hive
hive.script=dws_customer_daily.sql
name=dws_customer_daily
description=客户每日汇总
dependsOn=dwd_customer_info,dwd_loan_info,dwd_repayment_info

# dws/dws_loan_risk_daily.job
type=hive
job.type=hive
hive.script=dws_loan_risk_daily.sql
name=dws_loan_risk_daily
description=贷款风险每日汇总
dependsOn=dwd_loan_info,dwd_repayment_info
```

#### 2.2.4  DWS 层到 ADS 层应用数据（ads 层）

properties

```
# ads/ads_customer_risk_profile.job
type=spark
spark.master=yarn
spark.name=customer_risk_profile
spark.submit.args=--class com.bank.risk.CustomerRiskProfile /path/to/risk-profile.jar
name=ads_customer_risk_profile
description=客户风险画像
dependsOn=dws_customer_daily,dws_loan_risk_daily

# ads/ads_overdue_prediction.job
type=spark
spark.master=yarn
spark.name=overdue_prediction
spark.submit.args=--class com.bank.model.OverduePrediction /path/to/overdue-model.jar
name=ads_overdue_prediction
description=逾期预测模型
dependsOn=dws_loan_risk_daily
```

#### 2.2.5 报表生成与应用

properties

```
# report/daily_risk_report.job
type=command
command=python /scripts/generate_risk_report.py ${dt}
name=daily_risk_report
description=每日风险报表
dependsOn=ads_customer_risk_profile,ads_overdue_prediction

# report/executive_dashboard.job
type=command
command=sh /scripts/update_dashboard.sh ${dt}
name=executive_dashboard
description=高管仪表盘数据更新
dependsOn=daily_risk_report
```

#### 2.2.6 异常处理与监控

properties

```
# monitor/data_quality_check.job
type=command
command=python /scripts/data_quality_check.py ${dt}
name=data_quality_check
description=数据质量检查
dependsOn=dwd_customer_info,dwd_loan_info,dwd_repayment_info

# alert/alert_on_failure.job
type=command
command=python /scripts/send_alert.py ${job.name} ${azkaban.flow.status}
name=alert_on_failure
description=任务失败告警
onFail=1
```

#### 2.2.7 依赖关系特点

1. **多层级依赖**：从数据源抽取到最终报表生成，形成了多层级的依赖关系链
2. **并行执行**：
   - 不同业务主题的数据抽取任务可以并行执行（如客户信息、贷款信息、还款信息抽取）
   - 无依赖的清洗任务可以并行执行
3. **扇入扇出结构**：
   - DWS 层任务通常依赖多个 DWD 层任务（扇入）
   - ADS 层任务可能为多个报表任务提供数据（扇出）
4. **监控与告警集成**：
   - 数据质量检查任务监控关键数据节点
   - 告警任务作为全局失败处理机制
5. **参数传递**：
   - 使用 Azkaban 内置变量（如 ${dt}）传递日期参数
   - 支持作业间参数传递（通过 output.properties）

#### 2.2.8 实际工作中的优化建议

1. 对于大型任务，考虑使用`condition`参数进行条件执行：

   properties

   ```
   condition=success(dwd_customer_info) && success(dwd_loan_info)
   ```

2. 对关键路径上的任务设置优先级：

   properties

   ```
   priority=100 
   ```

3. 为耗时任务设置适当的超时时间：

   properties

   ```
   timeout=3600000  # 单位为毫秒，此处为1小时 
   ```

4. 使用 Azkaban 的`cluster`功能将相关任务分组管理：

   properties

   ```
   cluster=risk-analysis
   ```

### 2.3 调度全流程文字表述

```sql
在银行离线信贷数仓项目中，Azkaban 作为任务调度工具，贯穿数据处理全流程，保障数据的高效流转与按时产出。

数据采集阶段，Azkaban 负责调度从银行信贷业务系统、第三方征信系统等多源数据源抽取原始数据的任务，将数据同步至数据仓库的 ODS（原始数据层），为后续处理提供基础数据。例如，每日定时从核心信贷系统抽取贷款申请、还款记录等数据，从征信系统获取客户信用评分等信息。

清洗转换阶段，Azkaban 触发 ETL（Extract，Transform，Load）任务，对 ODS 层数据进行格式统一、异常值处理、空值填充等清洗操作，并按照数据仓库的设计规范，将清洗后的数据加载到 DWD（明细数据层）。比如，将不同系统中客户身份证号的格式统一，对缺失的客户联系方式进行合理填充。

分层处理阶段，Azkaban 按照数据仓库的分层架构依次调度任务。先从 DWD 层抽取数据，经过聚合、关联等复杂计算，生成 DWS（汇总数据层）的宽表数据，用于统计各类信贷业务指标，如各地区贷款余额、不同产品的逾期率等；再基于 DWS 层数据，根据业务需求计算出 ADS（应用数据层）的报表数据，供业务部门分析使用，像生成月度信贷业务分析报告数据。

任务监控与调度策略方面，Azkaban 具备强大的监控告警功能。在任务执行过程中，实时监测任务状态，一旦发现任务失败或延迟，立即通过邮件、短信等方式通知运维人员，以便快速定位和解决问题。同时，根据银行信贷业务的日终结算、月报生成等周期性需求，设置定时调度策略，确保数据按时、准确产出。例如，每日凌晨 1 点启动日终数据处理任务，每月 1 号凌晨执行月度报表数据计算任务。

通过 Azkaban 对任务的合理调度与有效监控，银行离线信贷数仓项目能够高效、稳定地运行，为信贷业务的风险评估、决策支持等提供可靠的数据支撑。
```



## 3.Ozzie调度

### 3.1 **Oozie 是什么？主要解决了什么问题？**
  - Oozie 是 Hadoop 生态中的一个工作流调度系统，用于管理和协调在 Hadoop 集群上运行的各种作业（如 MapReduce、Hive、Pig、Shell、Sqoop 等）。它支持定时、依赖、条件触发等复杂任务调度场景。

### 3.2 **Oozie 的核心组件有哪些？分别有什么作用？**
  - 核心组件包括：Workflow（工作流）、Coordinator（协调器）、Bundle（捆绑），以及 Action（动作）。
      - Workflow：描述任务之间的依赖关系和执行顺序。
      - Coordinator：定时或基于数据事件触发工作流的运行。
      - Bundle：多个 Coordinator 的集合，便于批量管理。
      - Action：工作流中的具体操作节点，比如 MR、Hive、Shell、Java、FS、Email 等。

### 3.3 **Oozie 的工作流（Workflow）如何设计？常见节点有哪些？**
  - 工作流通过 XML 定义，常见节点有：
      - start/end/kill（流程控制）
      - action（具体任务）
      - decision（条件判断）
      - fork/join（并行/合并）
      - sub-workflow（子工作流）

### 3.4 **Oozie Coordinator 的作用是什么？有哪些典型应用场景？**
  - Coordinator 用于定时或基于数据驱动自动启动工作流。典型场景如：每天凌晨定时跑数据同步、监听某目录有新数据后自动触发下游作业。

### 3.5 **Oozie 支持哪些类型的 Action？举例说明实际用法。**
  - 支持的 Action 类型有：MapReduce、Hive、Pig、Shell、Sqoop、Java、FS、Email、Distcp、Sub-workflow 等。例如 Shell Action 可用于执行自定义脚本，FS Action 可创建或删除 HDFS 目录。

### 3.6 **如何在 Oozie 工作流中传递参数？如何配置变量？**
  - 参数可通过 `job.properties` 文件定义，也可以在 workflow.xml 里用 `${变量名}` 占位，Oozie 启动任务时会自动替换变量。

### 3.7 **Oozie 工作流失败后如何进行错误处理和重试？**
  - 可以通过设置 `kill` 节点自定义失败处理逻辑，部分 action（如 Java/Shell）可配置 `retry-max`、`retry-interval` 实现自动重试。

### 3.8 **Oozie 与 Airflow 有哪些主要区别？（补充型问题）**
  - Oozie 更适合 Hadoop 生态内部作业调度，基于 XML 配置，强依赖 HDFS。Airflow 是通用化调度框架，支持更多类型的任务，采用 Python 代码定义 DAG，灵活性更高。

### 3.9 **实际工作中遇到 Oozie 调度失败，你会如何排查？**
常规思路：检查 Oozie Web UI 日志、YARN/MapReduce/Hive 的任务日志、Action 的输出日志；排查资源瓶颈、配置错误、依赖文件缺失等。

## 4.几种调度器的区别

### **一、基础信息对比**

| **特性**       | **Azkaban**        | **Airflow**           | **Oozie**          | **Apache DolphinScheduler（海豚）** |
| -------------- | ------------------ | --------------------- | ------------------ | ----------------------------------- |
| **所属生态**   | 独立项目           | 独立项目              | Hadoop 生态组件    | 独立项目                            |
| **开发语言**   | Java               | Python                | Java               | Java                                |
| **开源协议**   | Apache License 2.0 | Apache License 2.0    | Apache License 2.0 | Apache License 2.0                  |
| **社区活跃度** | 一般               | 高（Apache 顶级项目） | 稳定               | 高（Apache 顶级项目）               |

### **二、功能特性对比**

| **特性**         | **Azkaban**                       | **Airflow**                           | **Oozie**                         | **Apache DolphinScheduler（海豚）**          |
| ---------------- | --------------------------------- | ------------------------------------- | --------------------------------- | -------------------------------------------- |
| **工作流定义**   | `.job` 文件（依赖关系）           | Python 代码（DAG）                    | XML 配置文件                      | 可视化拖拽 + YAML/JSON                       |
| **任务类型支持** | Shell、Java、Hive 等              | 支持 40 + 种（SQL、Python、Spark 等） | Hadoop 生态（MapReduce、Hive 等） | 支持 40 + 种（SQL、Python、Spark、Flink 等） |
| **调度策略**     | Cron 表达式、依赖触发             | Cron 表达式、依赖触发、动态 DAG       | Cron 表达式、依赖触发             | Cron、事件触发、API 触发                     |
| **可视化界面**   | 基础界面（依赖图、日志查看）      | 完整界面（DAG 可视化、任务监控）      | 简单界面（主要通过命令行）        | 全功能可视化（工作流设计、监控、告警）       |
| **权限管理**     | 基础角色权限（管理员、用户）      | 基于 RBAC（项目、DAG、用户组）        | 基于 Hadoop 权限模型              | 细粒度权限（工作流、项目、资源）             |
| **分布式支持**   | 主从架构（Web Server + Executor） | 支持分布式（CeleryExecutor）          | 依赖 YARN 资源调度                | 分布式架构（Master/Worker/API）              |

### **三、技术架构对比**

| **特性**     | **Azkaban**              | **Airflow**                    | **Oozie**            | **Apache DolphinScheduler（海豚）** |
| ------------ | ------------------------ | ------------------------------ | -------------------- | ----------------------------------- |
| **存储方式** | MySQL                    | PostgreSQL、MySQL 等           | MySQL                | MySQL、PostgreSQL 等                |
| **执行模式** | 基于 Executor 的任务执行 | 基于 Worker 的任务执行         | 依赖 Hadoop YARN     | 基于 Worker 的任务执行              |
| **扩展性**   | 需自定义插件             | 丰富的插件生态                 | 依赖 Hadoop 生态扩展 | 插件化设计，易于扩展新任务类型      |
| **容错机制** | 任务重试、失败邮件通知   | 任务重试、告警集成（Slack 等） | 任务重试、依赖检查   | 任务重试、失败告警、暂停 / 恢复     |

### **四、适用场景对比**

| **场景**            | **Azkaban**                 | **Airflow**               | **Oozie**             | **Apache DolphinScheduler（海豚）** |
| ------------------- | --------------------------- | ------------------------- | --------------------- | ----------------------------------- |
| **轻量级调度**      | ✅                           | ✅                         | ❌                     | ✅                                   |
| **复杂工作流**      | ❌（依赖关系复杂时维护困难） | ✅（Python 代码灵活）      | ✅（适合 Hadoop 任务） | ✅（可视化设计 + 子工作流）          |
| **多租户环境**      | ❌（权限模型简单）           | ✅                         | ❌（权限依赖 Hadoop）  | ✅（细粒度权限控制）                 |
| **实时 / 流式任务** | ❌                           | ✅（需额外配置）           | ❌                     | ✅（原生支持 Flink 等）              |
| **云原生环境**      | ❌                           | ✅（支持 Kubernetes 部署） | ❌                     | ✅（支持 Kubernetes 部署）           |

### **五、部署与维护对比**

| **特性**       | **Azkaban**        | **Airflow**                     | **Oozie**              | **Apache DolphinScheduler（海豚）** |
| -------------- | ------------------ | ------------------------------- | ---------------------- | ----------------------------------- |
| **部署复杂度** | 低（单节点或主从） | 中（需配置数据库、消息队列）    | 高（依赖 Hadoop 集群） | 中（分布式多组件）                  |
| **学习成本**   | 低（简单语法）     | 中（需学习 Python 和 DAG 概念） | 高（XML 配置复杂）     | 低（可视化界面友好）                |
| **云服务支持** | 需自行部署         | 支持云托管（如 AWS MWAA）       | 需自行部署             | 支持云托管（如阿里云 EMR）          |

### **六、性能对比**

| **指标**           | **Azkaban**                | **Airflow**         | **Oozie**                | **Apache DolphinScheduler（海豚）** |
| ------------------ | -------------------------- | ------------------- | ------------------------ | ----------------------------------- |
| **任务并发量**     | 中等（依赖 Executor 配置） | 高（分布式 Worker） | 中等（受 YARN 资源限制） | 高（分布式架构 + 资源隔离）         |
| **资源利用率**     | 一般                       | 高（动态资源分配）  | 依赖 Hadoop 优化         | 高（资源池管理）                    |
| **大规模任务处理** | 有限                       | 成熟                | 适合 Hadoop 生态         | 成熟（支持上万任务）                |

### **七、总结与选择建议**

- **选择 Azkaban**：
  需求简单、快速部署、以 Shell/Hive 为主的工作流。
- **选择 Airflow**：
  复杂工作流（Python 驱动）、需动态生成 DAG、云原生环境。
- **选择 Oozie**：
  纯 Hadoop 生态、已有 Hadoop 集群、需与 Hadoop 安全机制深度集成。
- **选择海豚调度器**：
  企业级复杂场景、多技术栈混合、需高级可视化和精细化权限管理。

# 十四.数据质量

### 一、总体目标

确保数据的**完整性**、**准确性**、**一致性**和**时效性**，为下游系统提供高质量的数据输入。

---

完成 ETL后会做一些

### 二、数据校验维度

- **格式校验（Format Validation）**
  - 数据类型（如整型、浮点型、字符串等）
  - 字段长度限制
  - 字段格式（如日期格式 yyyy-MM-dd，邮箱格式等）

- **完整性校验（Completeness）**
  - 非空字段校验（如主键、必填字段）
  - 外键存在性校验（引用字段必须在主表中存在）
  - 空值处理等

- **准确性校验（Accuracy）**
  - 与标准字典值比对（如省市区代码）
  - 金额/数量计算是否符合逻辑
  - 正负值限制、数值范围控制

- **一致性校验（Consistency）**
  - 多表字段一致性（如用户ID、业务编号）
  - 时间逻辑关系（如开始时间应早于结束时间）

- **唯一性校验（Uniqueness）**
  - 主键、唯一索引字段在系统内是否唯一

- **及时性校验（Timeliness）**
  - 数据采集是否在合理时间窗口内
  - 实时数据是否延迟超过阈值

---

### 三、校验流程设计

- **数据进入前**
  - API 入参校验（后端接口层）
  - 数据导入时前端校验提示  客户原表 10000 200列 数字列 sum(总数) =99999

- **数据入库前**
  - ETL 阶段：使用脚本/工具进行批量规则校验
  - 数据落地临时表后，通过SQL进行规则比对

- **数据入库后**
  - 定时任务校验（如每日数据质量报告）
  - 与历史数据比对（数据漂移分析）

---

### 四、技术实现方式

- **SQL 脚本规则集（如使用 Presto/Hive 对大数据进行校验）**
- **规则引擎（如 Drools、自研规则服务）**
- **数据质量平台（如 AWS Deequ、Apache Griffin）**
- **数据可视化展示结果（如 Grafana、Superset）**

---

### **五、异常处理机制**

- **日志记录**：所有校验失败需记录日志，包括字段、行号、错误原因

  **目标**：全面记录校验失败的详细信息，便于溯源与分析。

  **细节实现**：

  - 每条校验失败记录包含以下字段：
      - 数据源（表名、文件名）
      - 字段名
      - 原始值
      - 错误类型（格式错误、缺失值、不一致等）
      - 错误描述（如“邮箱格式不合法”）
      - 校验规则编号（便于归类分析）
      - 时间戳、操作人/任务名（ETL脚本、接口等）
  - 存储方式：
      - 小规模数据：存储在日志文件或数据库错误表中
      - 大数据场景：使用日志采集工具（如Fluentd、Logstash）+集中日志平台（如ELK）

  ---

- **报警机制**：严重错误自动触发报警（邮件/钉钉/飞书）

  **目标**：对关键异常快速通知相关责任人，避免问题扩散。

  **细节实现**：

  - **报警触发条件**（配置阈值）：
      - 单条规则错误数超过X条
      - 数据完整性异常占比超过X%
      - 核心业务字段缺失（如交易金额为 null）
      - 当日错误数高于历史均值X倍（异常波动）
  - **报警方式**：
      - 企业微信/钉钉机器人推送
      - 邮件通知（含错误摘要、附件）
      - Prometheus+Alertmanager 实现监控告警
  - **报警分级处理**：
      - P0（严重）：立即电话通知、影响系统运行
      - P1（重要）：10分钟内钉钉通知责任人
      - P2（一般）：定时邮件汇总

- **回滚处理**：对于关键业务数据，发现错误时自动或人工触发回滚

  **目标**：当发现数据异常或入库错误，及时撤销已入库数据，防止污染系统。

  **细节实现**：

  - 支持的回滚方式：
      - **软删除**：设置`is_valid = 0`标记为失效
      - **事务回滚**：在入库流程中出现严重异常则全量撤销事务
      - **数据快照**：使用快照表记录关键数据变更前内容，可恢复至前状态
  - 回滚触发方式：
      - 自动：规则命中严重等级自动触发
      - 手动：运营/数据质量人员审批后触发回滚脚本

- **人工复核**：提供数据质量问题的复核和审批流程

  **目标**：对无法自动处理的复杂异常，提供人工介入通道。

  **细节实现**：

  - 异常记录自动入驻复核队列
  - 人工界面提供：
      - 异常数据查看
      - 原始数据比对
      - 快捷标记“误报”“需清洗”或“确认错误”
  - 复核结果入库，用于优化规则（如规则松绑或修正）

---

### 六、结果反馈与追踪

- **数据质量评分模型**（如 completeness 80%、accuracy 95%）
- **历史趋势跟踪**（支持时间序列分析）
- **问题责任归属追踪**（数据出错来源责任人标识）

# 十五.其他

## 1.增量表,全量表,拉链表,快照表的区别

| 类型       | 是否保留历史 | 数据更新方式         | 主要作用                     | 特点                                                  |
| ---------- | ------------ | -------------------- | ---------------------------- | ----------------------------------------------------- |
| **增量表** | 否           | 只新增或更新变化部分 | 捕捉变化数据                 | 数据量小，加载快，但不完整，需依赖主表                |
| **全量表** | 否           | 每次全表覆盖         | 保持当前最新状态             | 数据完整但冗余，资源消耗大                            |
| **拉链表** | 是           | 更新有效区间         | 保留历史变化轨迹（慢变维）   | 有效期字段+主键，插入新记录或更新失效日期，空间占用大 |
| **快照表** | 是           | 定期备份全表         | 存每个时间点数据（全表快照） | 横向扩展，一般按天/周保存全表，适用于对账、报表回溯   |

### 1.1 增量表（Incremental Table）

**面试说法：** “用于存储某段时间内新增或变化的数据，通常通过 CDC 或时间戳筛选。常作为中间层临时表或用于优化 ETL 性能。通常我们交易流水、接口拉取数据会选取增量表，小巧、便于调度，但不是最终表”

- 示例：20240528日新增交易记录

------

### 1.2 全量表（Full Table）

**面试说法：** “每次从源系统拉取全部数据覆盖掉旧数据，只保留当前快照，不保留历史。每日客户主表等用的是”

- 示例：每日客户主表

------

### 1.3. 拉链表（SCD Type 2，Slowly Changing Dimension）

**面试说法：** “用于记录维度数据历史变更过程，通过有效期（开始时间/结束时间）来区分不同版本，适合慢变维维度。营业部、员工职位等有变更轨迹的数据往往会用拉链去处理”

------

### 1.4. 快照表（Snapshot Table）

**面试说法：** “定期对某张表做全表快照，保留当时数据状态。适合用于历史对账、回溯分析。日终结算表、每日用户资产快照都会选用快照表记录，”

示例：每日客户资金余额表（一个时间戳字段标识快照日期）

## 2.虚拟列和普通列的区别 

### 2.1普通列 vs 虚拟列（生成列）对比表

| 对比维度     | 普通列（物理列）               | 虚拟列（生成列 / 计算列）                    |
| ------------ | ------------------------------ | -------------------------------------------- |
| 📌 定义方式   | 显式定义并存储在表中           | 基于其他列通过表达式计算生成，不实际存储     |
| 📌 存储空间   | 占用物理存储                   | 默认不占空间（*除非设为持久化 STORED 类型*） |
| 📌 更新方式   | 插入或更新时由用户手动提供     | 不可手动修改，由数据库自动根据表达式计算     |
| 📌 查询性能   | 查询时直接读取，性能稳定       | 可能涉及实时计算，复杂表达式影响查询性能     |
| 📌 创建方式   | 普通字段：`col_name data_type` | MySQL: `col_name AS (表达式) [VIRTUAL        |
| 📌 用途       | 存储实际业务数据               | 简化查询逻辑、封装计算逻辑、作为索引辅助列   |
| 📌 可否建索引 | 可建索引                       | VIRTUAL 类型不行，STORED 类型可以建          |

------

### 2.2 MySQL 示例（虚拟列）

sql

复制编辑

`CREATETABLEorders (   unit_priceDECIMAL(10,2),   quantityINT,   total_priceDECIMAL(10,2)AS(unit_price*quantity) VIRTUAL );`

###  特点：

- `total_price`不实际存储，只在查询时计算
- 若改为`STORED`，则值会保存到磁盘，可建索引

------

### 2.3  Oracle 示例（虚拟列）

sql

复制编辑

`CREATETABLEemployees (   first_name VARCHAR2(50),   last_name  VARCHAR2(50),   full_name  VARCHAR2(100) GENERATED ALWAYSAS(first_name||' '||last_name) VIRTUAL );`

------

### 2.4 使用场景建议

| 使用普通列 ✅                  | 使用虚拟列 ✅                       |
| ----------------------------- | ---------------------------------- |
| 存储业务主数据 / 外部接口写入 | 某些字段是派生逻辑，不希望重复计算 |
| 查询频繁、需要性能稳定        | 仅少量使用、可接受轻度计算成本     |
| 需建索引 / 排序字段           | 需要隐藏复杂计算逻辑，如全名、金额 |

------

### 2.5 面试总结表达模板（推荐）

> “普通列是真实存储字段，适合承载主数据；虚拟列是基于其他字段计算生成的字段，在 MySQL 和 Oracle 中常用于封装派生逻辑、简化查询。我在做宽表设计时，会将部分如‘总金额’、‘全名’等字段设计为虚拟列，避免重复计算逻辑，同时控制存储开销。”

## 3.工作中遇到的问题

###   3.1 工作中遇到的非 SQL 脚本稳定性问题（拓展版）

#### 3.1.1 参数传递异常

| 问题类型             | 具体表现                                             | 我的处理方式                                                 |
| -------------------- | ---------------------------------------------------- | ------------------------------------------------------------ |
| 参数为空或格式错误   | 如`${biz_date}`为空、或传入了`2024/05/20`非法格式    | 脚本中加入默认值与正则校验：`if [[ ! $biz_date =~ ^[0-9]{8}$ ]]` |
| 上下游变量命名不一致 | 上游输出`run_date`，下游读取`biz_date`，导致参数丢失 | 统一命名规范 + shell 参数打印日志 + 空值退出校验             |
| 多级传参顺序错乱     | A 传给 B 再传给 C 时，参数未层层传下去               | 所有 Shell 脚本加`$1 $2`显式传参，子脚本内用`$1`接收         |

✅ **解决原则：**参数提前校验 + 日志打印 + 统一命名规范

------

#### 3.1.2  路径依赖错误

| 问题类型        | 具体表现                                           | 我的处理方式                                          |
| --------------- | -------------------------------------------------- | ----------------------------------------------------- |
| Hive 分区未就绪 | 脚本执行时分区数据还没到，结果返回空表             | `show partitions`判断 + 重试机制（sleep + retry）     |
| 文件路径未生成  | 脚本依赖的 HDFS 文件目录尚未产出或目录命名不一致   | `hdfs dfs -test -e`检查目录是否存在，失败则终止或报警 |
| 输出路径冲突    | `insert overwrite directory`报错，因目标路径已存在 | 每次写前先清理旧路径：`hadoop fs -rm -r -skipTrash`   |

✅ **解决原则：**路径存在性校验 + 命名规范统一 + 脚本中清理旧路径

------

#### 3.1.3  Shell 脚本流程控制问题

| 问题类型             | 具体表现                                         | 我的处理方式                                               |
| -------------------- | ------------------------------------------------ | ---------------------------------------------------------- |
| 某步失败脚本仍返回 0 | 某个步骤失败（如 HDFS 写入失败），但脚本继续运行 | 每关键步骤后加`if [ $? -ne 0 ]; then exit 1; fi`           |
| 没有日志落盘         | 报错时日志只在屏幕，不便调试                     | 所有输出统一用`>> run.log 2>&1`重定向                      |
| 多步骤未使用函数封装 | 逻辑冗长、流程难维护                             | 用函数封装步骤，规范输出格式，如：`log_info`,`check_param` |

✅ **解决原则：**关键步骤强制退出 + 结构封装 + 日志统一落盘

------

#### 3.1.4. 调度系统配置不当

| 问题类型       | 具体表现                               | 我的处理方式                                             |
| -------------- | -------------------------------------- | -------------------------------------------------------- |
| 任务依赖未设置 | 下游比上游先执行，导致数据未准备就绪   | 在 Azkaban 或 DolphinScheduler 中正确配置`depends_on`    |
| 调度频率不匹配 | 脚本每小时跑一次，但依赖数据是每日产出 | 设置调度粒度与数据频率一致，或引入补数参数控制           |
| 参数未传入     | 调度界面未传参数，脚本中变量为空       | 在`.job`文件或调度 UI 中定义默认参数，或脚本中补充默认值 |

✅ **解决原则：**调度依赖配置准确 + 调度频率与数据频率匹配 + 参数下发完整

------

#### 3.1.5 历史文件/中间数据未清理

| 问题类型            | 具体表现                                       | 我的处理方式                              |
| ------------------- | ---------------------------------------------- | ----------------------------------------- |
| 中间 Hive 表未清空  | 多次 insert 导致数据重复                       | 改为`insert overwrite`或先`TRUNCATE`表    |
| HDFS 输出目录未删除 | `insert overwrite directory`报错               | 使用`hadoop fs -rm -r`删除旧目录          |
| 本地缓存文件干扰    | 多次运行脚本产出临时文件未清理，影响下一次运行 | 脚本最后增加`rm -f *.tmp *.log`等清理操作 |

✅ **解决原则：**中间表/目录先清理再写入 + 执行完自动清理临时文件

------

#### 3.1.6 面试总结表达（建议这么说）

> “我在项目中遇到过不少非 SQL 层面导致脚本失败的问题，比如调度参数传错、路径依赖出错、shell 脚本中某步失败没退出等。后来我对所有上线脚本增加参数校验、路径检查、日志落盘与统一变量命名规范，提升了整个调度链的稳定性，也便于故障快速定位。”

------

### 3.2 协作交付问题

#### 3.2.1 下游需求反复变动

| **问题现象**     | 下游部门（BI/策略/运营）频繁更改字段定义或指标口径，例如月活口径变为“必须有交易”；字段输出格式由“整型”改为“文本”；或不断新增字段，导致脚本多次返工。某次改口径时未及时通知数据侧，导致月报指标对不上，引发误会。 |
| ---------------- | ------------------------------------------------------------ |
| **根本原因**     | 业务与数据团队沟通不到位，需求缺文档、不锁版本；技术侧未设置“变更确认”机制 |
| **我的处理方式** |                                                              |

1. 开发前统一用《字段设计确认表》或《接口字段模板》进行需求冻结，确认后方可开发
2. 每个数据交付（如接口表、汇总表）都出具字段定义说明（字段名/类型/含义/备注）
3. 对于有稳定输出的数据，设立接口契约机制，如字段新增必须提前沟通 + 向后兼容
4. 建立“字段/指标变更登记表”，记录每一次口径调整、变更影响范围和责任人

> ✅**一句话总结表达：**“后续面对下游需求反复修改的问题，我和也业务方沟通清楚了指标开发前的字段确认模板和指标口径登记表的标准 确定流程正义性，提升了前期沟通效率，也降低了中后期返工率。”

------

### 3.3 业务口径理解偏差

#### 3.3.1 同一指标多种定义

| 例子：月活跃客户（MAU）                     |
| ------------------------------------------- |
| ❌ 部门 A 定义：登录过系统的客户即为活跃客户 |
| ❌ 部门 B 定义：登录+交易才算活跃            |
| ❌ 部门 C 定义：打开 APP 即为活跃            |

**我的处理：**

后续 建立统一的《指标定义文档》并版本管理

- 每个核心指标口径加“字段解释 + 来源表 + 粒度 + 时间定义”说明
- 在 Hive 建统一的`dim_metric_definition`指标表供系统引用

------

#### 3.3.2 字段含义理解偏差

| 例子：字段`is_new_customer`            |
| -------------------------------------- |
| ❌ A 认为：首笔交易发生在本月即为新客户 |
| ❌ B 认为：首次开户日期在本月才是新客户 |
| ❌ C 认为：首登录在本月就算新           |

**我的处理：**

- 数据接口文档明确字段含义和计算逻辑
- 所有标签字段都加时间范围限定，如`is_new_customer_30d`
- 开发前和下游对字段进行口头或文档确认

------

#### 3.3.3 逻辑假设未对齐

| 例子：客户活跃天数统计                               |
| ---------------------------------------------------- |
| ❌ 有人用`COUNT(DISTINCT login_day)`                  |
| ❌ 有人用`DATEDIFF(MAX(login_date), MIN(login_date))` |
| ❌ 有人按交易天数统计                                 |

#### 3.3.4 我的处理

- 和业务侧确认“活跃”是行为类型、登录还是交易
- 做多种计算方式对比，给出建议，再由业务确认最终版本
- SQL 中标注版本与方法，便于以后回溯与修订

------

#### 3.3.5 根本原因总结

| 原因                     | 说明                                     |
| ------------------------ | ---------------------------------------- |
| 没有统一文档管理         | 多人多口径，结果不一致                   |
| 没有版本控制与变更记录   | 口径变了但没人通知数据开发               |
| 沟通只靠口头，不写确认单 | 理解偏差未显性暴露，直到结果出问题才发现 |

------

#### 3.3.6 我的实际做法总结

| 措施                            | 说明                                           |
| ------------------------------- | ---------------------------------------------- |
| 📌 建立指标字典表（Hive 或文档） | 所有业务核心字段都有标准定义 + 示例 + 口径编号 |
| 📌 提前做口径比对 + 示例数据     | 不同团队口径冲突的，用数据对比推动统一         |
| 📌 接口字段确认表                | 每个对接下游的表都要过一遍字段确认，防止误解   |
| 📌 报告中标明指标定义来源        | 提高数据使用的透明度，防止二次传播误解         |

------

#### 3.3.7 面试总结表达

> “之前工作中，我遇到过因为业务口径理解不一致导致同一指标在报表与明细表不一致的情况。为避免这类问题，我和业务以及团队的开发成员（or组长带领我们和业务），更新了指标字典表的规范，项目中任何一个字段都会有明确定义、如：示例、来源逻辑。同时，开发前会与业务方确认关键字段含义，并对接口字段出具说明文档。上线数据也会标注口径版本，保证数据可追溯、可解释。后续的开发中沟通成本和返工的问题是有很多改善的”

------

### 3.4 任务调度问题

#### 3.4.1 任务调度常见问题分类与说明

| 问题类别              | 具体表现                                                   |
| --------------------- | ---------------------------------------------------------- |
| 1. ❌ 依赖配置不当     | 下游早于上游执行，数据未就绪就被消费，导致空跑或脏数据传导 |
| 2. ❌ 参数传递异常     | 调度未传入参数或格式错误，导致 Hive 分区不命中，查询空表   |
| 3. ❌ 重复执行或漏执行 | 调度调度策略设置错，任务重复跑 or 跑丢某天的数据           |
| 4. ❌ 重试策略无效     | 短暂性失败后无重试，任务终止；或者重试太频繁压垮系统       |
| 5. ❌ 并发与资源冲突   | 多个任务同时占用资源导致 driver 卡死、OOM、调度堆积        |
| 6. ❌ 监控不到位       | 脚本失败或数据为空无人知晓，影响下游链路                   |

------

#### 3.4.2 真实问题场景 + 我的处理方法

------

##### 3.4.2.1 依赖配置不当 → 空表 / 空跑

| 场景：     | 下游任务在上游表未完成写入前执行，结果 select 空表导致报表数据全为 0 |
| ---------- | ------------------------------------------------------------ |
| 我的做法： | 使用 Azkaban / DolphinScheduler 配置显式依赖（depends_on） 并在脚本中加`check_hive_partition`函数校验上游数据是否生成，未生成则 sleep + retry 或 fail fast确保上有 |

------

##### 3.4.2.2  调度参数未传 or 错误 → 报错或逻辑错误

| 场景：     | 调度参数未传`${biz_date}`，SQL 实际执行为`WHERE dt=''`，跑了空分区但任务显示成功 |
| ---------- | ------------------------------------------------------------ |
| 我的做法： | 所有脚本开头加参数校验`if [ -z "$biz_date" ]; then echo "missing param"; exit 1; fi`，并加日志打印参数确认 |

------

##### 3.4.2.3 重复跑 or 漏跑历史任务

| 场景：     | 补跑某天时，调度系统默认重新跑今天，或某天脚本挂了没人补，后续数据断层 |
| ---------- | ------------------------------------------------------------ |
| 我的做法： | 使用调度系统的“手动补数功能”补历史，产出的表名或分区必须包含日期参数，便于补数据与回溯；并设置`run_date`参数不可默认空 |

------

##### 3.4.2.4 重试策略不当 → 资源浪费或故障扩大

| 场景：     | 某脚本失败后系统连续重试多次，加重资源负担；另一个任务失败一次就终止 |
| ---------- | ------------------------------------------------------------ |
| 我的做法： | 设置`max_retries=2`并加入合理间隔`retry_interval=5min`；同时脚本自身 catch 报错并写入自定义日志表供监控查看 |

------

##### 3.4.2.5 并发冲突 → 卡死、堆积

| 场景：     | 多个任务集中调度（如每天零点同时触发），Spark/YARN 容量不够，出现 Driver pending 或 OOM |
| ---------- | ------------------------------------------------------------ |
| 我的做法： | 将非核心任务调度错峰执行；为大任务设置专属队列或提前预留资源；脚本参数中设置 executor 内存和并发数上限，避免资源抢占 |

------

##### 3.4.2.6 监控与报警机制缺失

| 场景：     | 某调度任务失败，但调度平台未设置报警；开发下班没看到，导致后续数据链断层 |
| ---------- | ------------------------------------------------------------ |
| 我的做法： | 整合钉钉 / 企业微信告警通知机制，脚本失败或数据量异常自动推送告警   同时将任务执行结果与关键输出写入监控日志表，供平台统一看板 |

------

#### 3.4.3 面试总结表达（可直接使用）

> “在数据调度中我遇到过参数未传、上游未完成下游就执行、补数漏跑、YARN 堵塞等问题。为此我统一了参数校验模板、配置了调度依赖关系和手动补数策略，还通过脚本内加日志、钉钉告警，提升了整个调度链的可用性和透明度。”

------

### 3.5 SQL 性能问题

工作中遇到的比较多的问题

#### 3.5.1 SQL 性能问题常见类型（按问题维度划分）

| 分类              | 常见问题                                            |
| ----------------- | --------------------------------------------------- |
| 🟠 1. 语法层问题   | SELECT *、嵌套子查询、函数包裹字段、重复聚合        |
| 🟠 2. 逻辑层问题   | 表关联顺序不合理、JOIN 条件缺失、GROUP BY 过多字段  |
| 🟠 3. 数据层问题   | 无分区（分桶）过滤、数据倾斜、重复扫描大表          |
| 🟠 4. 引擎层问题   | 没命中索引、shuffle 过大、reduce 过多、排序资源爆炸 |
| 🟠 5. 开发习惯问题 | 逻辑不拆层、调试困难、无日志输出、可读性差          |

------

#### 3.5.2 典型 SQL 性能问题案例 + 优化思路

------

##### 3.5.2.1 SELECT \* 拖慢查询

| 问题描述 | SELECT * 导致读取了大量无关字段，尤其在宽表中严重影响 IO 和网络传输 |
 | 优化方法 | 明确列出需要的字段，或建视图只暴露核心字段 |

------

##### 3.5.2.2 JOIN 未命中分区 → 全表扫描

| 问题描述 | Hive 中关联表未加分区条件，导致表扫描 TB 级数据 | | 优化方法 | 加`WHERE b.dt = '${biz_date}'`精准命中分区，降低扫描成本 |

------

##### 3.5.2.3 数据倾斜导致 reduce 卡死

| 问题描述 | 某些维度（如渠道 ID 为“99999”）出现大量重复，导致单个 reduce 任务过重 | | 优化方法 | 热点 key 加盐（如`concat(key, '_', rand()%10)`）后聚合，再去盐 |

------

##### 3.5.2.4 GROUP BY 多字段导致 shuffle 巨大

| 问题描述 | 同时 GROUP BY 8 个字段，其中 3 个是高基数字段，造成 reduce 数据倾泻 |
 | 优化方法 | 判断是否需要全部字段分组，可聚合提前简化维度，或拆分分层处理 |

------

##### 3.5.2.5 窗口函数未限制分区

| 问题描述 | 使用`ROW_NUMBER() OVER ()`未加 PARTITION BY，导致全表排序 | | 优化方法 | 指定合适的分区字段，如`OVER (PARTITION BY user_id ORDER BY ts)`|

------

##### 3.5.2.6  COUNT(DISTINCT) 过慢

| 问题描述 | 复杂的去重计数在大数据量下非常慢 | | 优化方法 | 使用`approx_count_distinct()`或 Spark 的`agg(approxCountDistinct())`函数优化估算 |

------

##### 3.5.2.7 重复访问大表

| 问题描述 | 同一大表在 SQL 中被引用多次，导致反复扫描（如多次 join） |
 | 优化方法 | 先将大表聚合后落中间表，后续只引用聚合结果 |

------

#### 3.5.3 调优工具与定位手段

| 工具/方式             | 用法                                         |
| --------------------- | -------------------------------------------- |
| 🔍 EXPLAIN PLAN        | 查看执行计划，判断是否走了全表扫描或索引命中 |
| 📊 SQL Profile/Trace   | Oracle/MySQL 可开启执行统计信息              |
| 🐝 Spark UI/Yarn 日志  | 查看每步执行耗时、shuffle 量、Task 执行情况  |
| 🧪 计时对比 + 抽样验证 | 多个 SQL 写法做 AB Test，选择最优方式        |

------

#### 3.5.4 面试总结语句（可直接使用)

> “我遇到过 SQL 性能瓶颈问题时候，首先考虑通过定位问题再哪？1. 数据层面 （1数据过多，2数据结构不合理_分区or分桶）2 sql逻辑层问题(表关联顺序不合理、JOIN 条件缺失、GROUP BY 过多字段) 3执行引擎层问题(如没命中索引、shuffle 过大、reduce 过多、排序资源爆炸)”再针对的去处理问题： 如：上面给到的案例2~3个

------

### 3.6 数据质量问题

#### 3.6.1 数据质量的五大维度（五性）

| 维度     | 含义说明                            | 常见问题                         |
| -------- | ----------------------------------- | -------------------------------- |
| ✅ 完整性 | 应有的数据是否都在                  | 分区缺失、字段空值、漏数         |
| ✅ 准确性 | 数据值是否真实反映业务              | 金额错、主键重复、时间错位       |
| ✅ 一致性 | 同一个字段/指标在多个系统是否一致   | 月报与明细对不上、接口字段不一致 |
| ✅ 唯一性 | 主键或组合键是否唯一                | 重复行、ID 重复                  |
| ✅ 及时性 | 数据是否准时到达、是否 T+0/T+1 准确 | 延迟、晚到、历史重跑错乱         |

------

#### 3.6.2 典型问题场景 + 我的应对方式

------

##### 3.6.2.1  数据漏数 / 分区未到

| 问题表现：| 明明数据正常跑完了，结果输出数据为 0 |
 | 原因：| 上游未生成当天分区，或者调度参数传错，导致 select 空表 |
 | 我的做法：|

- 使用`show partitions`做分区存在校验
- 加日志打印`run_date`参数
- 设置“上游数据未就绪不得运行”判断逻辑（shell check）

------

##### 3.6.2.2. 字段空值 / 关键字段缺失

| 问题表现：| 报表中出现客户等级为空、交易金额为 null 等异 常值 |
 | 原因：| 原始表字段为空未做清洗，或 join 表失败未控制 null |
 | 我的做法：|

- 在清洗层统一加`is null`统计
- 用`coalesce()`统一填充空值
- 设置关键字段空值告警（如金额、主键字段）

------

##### 3.6.2.3 同一个指标多系统不一致

| 问题表现：| 接口返回的“月交易金额”与报表、标签系统都对不上 |
 | 原因：| 业务口径理解不一致，开发者各自实现逻辑不同 |
 | 我的做法：|

- 建立《指标定义文档》统一口径
- 所有核心指标产出集中封装在 DWS 层统一调用
- 每月对核心指标做多系统比对校验

------

##### 3.6.2.4 主键冲突 / 数据重复

| 问题表现：| 明细表出现多个相同客户 + 日期的数据 |
 | 原因：| join 没去重，或 insert 重复跑了历史数据 |
 | 我的做法：|

- 使用`row_number()`+ 筛选最新数据
- insert 前`delete where dt=xxx`保证幂等
- 建主键唯一性检查脚本每日校验

------

##### 3.6.2.5 T+1 晚到数据未补

| 问题表现：| 昨日的客户数据今天才补到，导致统计出错 |
 | 原因：| 接口或日志数据晚到，未做 T+1 修正 |
 | 我的做法：|

- 设置晚到补数标志位，允许数据重跑
- 对关键口径设计“修复窗口期”，次日重算并对比差异
- 标记晚到字段`is_late=1`，下游灵活处理

------

#### 3.6.3 我做过的数据质量保障机制（面试可讲）

| 机制               | 内容说明                                                     |
| ------------------ | ------------------------------------------------------------ |
| ✅ 数据校验脚本     | 每日跑空值、重复值、主键唯一性检查                           |
| ✅ 数据告警通知     | 数据为 0、字段空值、延迟 > X 分钟自动钉钉+邮件通知开发脚本头文件的负责人 |
| ✅ 数据血缘可追溯   | 产出字段/表的源头都能追溯到上游，辅助定位问题                |
| ✅ 数据质量日志落表 | 每天写入质量监控表，可查历史趋势                             |

------

### 3.7 面试总结表达模板（可直接用)

> ```sql
> 一、非 SQL 脚本稳定性问题
> “在数据开发中，我遇到过因参数传递异常、路径依赖错误导致的脚本失败问题。比如曾有下游任务因上游未传递biz_date参数，误跑空分区数据。后来我在所有脚本中加入参数正则校验（如if [[ ! $biz_date =~ ^[0-9]{8}$ ]]），并通过hdfs dfs -test -e检查 HDFS 路径存在性。同时统一变量命名规范（如用run_date作为通用日期参数），搭配日志重定向>> run.log 2>&1，将脚本故障率从 30% 降到 5% 以下。”
> 
> 二、协作交付与业务口径问题
> “之前对接业务部门时，曾因‘月活跃客户’口径不一致（如登录定义、交易定义冲突）导致报表数据打架。我牵头建立了《指标定义文档》，为每个字段明确‘计算逻辑 + 时间范围 + 来源表’，例如is_new_customer_30d明确限定‘近 30 天首次开户’。同时推行《接口字段确认表》，开发前与业务方逐字段签字确认，后续需求变更时通过‘变更登记表’记录影响范围，将返工率从 40% 降至 10% 以内。”
> 
> 三、任务调度优化
> “调度系统曾出现下游任务早于上游执行的情况，比如报表任务在数据清洗未完成时就查询空表。我通过 Azkaban 配置显式依赖dependsOn，并在脚本中增加check_hive_partition函数（用show partitions校验分区存在）。针对资源冲突问题，将非核心任务错峰调度，为大任务设置 YARN 专属队列，使调度成功率从 85% 提升至 99%，同时通过钉钉告警机制实时通知任务失败，故障响应时间从 2 小时缩短到 10 分钟。”
> 
> 四、SQL 性能调优
> “处理千万级数据时，曾遇到 COUNT (DISTINCT) 耗时过久的问题，比如统计用户去重数时作业跑了 4 小时。通过替换为approx_count_distinct()函数，在误差率 < 5% 的情况下将耗时降至 20 分钟。另外针对数据倾斜，采用‘加盐聚合’策略（如concat(user_id, '_', rand()%10)）处理热点 key，使单个 reduce 任务耗时从 3 小时缩短到 30 分钟。优化后核心 SQL 平均执行效率提升 3-5 倍。”
> 
> 五、数据质量保障
> “曾发现明细表存在主键重复、字段空值等质量问题，例如交易金额字段出现 null 导致报表异常。我设计了三层保障机制：① 清洗层用coalesce()填充空值，对关键字段添加is null统计日志；② 每日运行校验脚本（空值率、重复率、分区完整性检查），通过钉钉告警（如空值率 > 5% 时通知）；③ 建立dim_metric_definition指标表，统一口径溯源。实施后数据质量问题发现时效从 T+1 提升至实时，核心表错误率下降 90%。”
> 回答逻辑总结
> ```
>
> 