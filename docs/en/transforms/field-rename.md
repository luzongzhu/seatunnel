# FieldRename

> FieldRename transform plugin

## Description

FieldRename transform plugin for rename field name.

启用来源的 `schema-changes.enabled` 后，字段重命名规则同样应用于 ADD、DROP、MODIFY、RENAME 和恢复事件。列顺序、列值和变更类型保持上游顺序，字段名、主键和唯一键同步转换；RENAME 同时转换原列名、新列名及位置引用。上游事件携带的 `changeAfter` 是已生效的实际 Schema，转换器直接采用它，不重复应用 DDL。恢复事件只刷新运行时 Schema，不重复执行物理 DDL。若重命名使两个字段产生相同输出名称（例如 `id`、`ID` 统一大写），初始化或结构变更立即失败，避免写入错列。

JDBC 写入在切换 Schema 前先写出旧缓冲，随后同步运行时主键名称与位置；多表写入在 DDL 成功后刷新按主键分队列的索引。因此新增首列、调整列序或主键列改名后，后续更新和删除仍按新 Schema 执行。目标连接器和数据库仍须支持对应 DDL；转换器的 Schema 一致性不代表任意目标库都支持所有结构变更。

结构同步不包含新增、删除或重新定义主键约束。普通列的 DROP、已有主键列的 RENAME 和恢复后的既有主键按上述规则同步；直接删除主键列时，来源可能仍携带失效的键元数据，作业会在键定位时失败，不能将其视为主键迁移成功，也不能推断剩余列自动形成新主键。

前置 `TableFilter` 只向匹配表转发结构事件，排除表的 DDL 不会进入该目标；匹配表使用当前实际 Schema，避免过滤后继续沿用初始化列序。

既有 JDBC 作业显式配置的目标主键可以不同于来源主键。工厂记录初始化时两者是否具有相同键身份，普通结构事件不会覆盖独立目标键；RENAME 只更新命中列。同源键恢复采用恢复事件中的完整键定义，即使旧列名已被其他列复用；独立目标键不因来源键变化而被替换。

同一物理目标由多个非 XA 写入副本共享时，结构变更屏障先通过已有 flush 回调写出全部旧缓冲，再执行一次物理 DDL，其他副本仅刷新运行态并保持各自键配置。某副本旧缓冲写出失败时，不对同一物理表继续执行 DDL；`CONTINUE_OTHER_TABLES` 隔离该组并保留无关目标的处理。目标独立键自身经历改名后跨重启恢复的完整列身份迁移仍需额外状态方案，不属于本模式的同源同键恢复承诺。

JDBC 的结构事件也允许缺少 `changeAfter`，副本按自身旧 Schema 推导运行态，仍只执行一次物理 DDL。运行态格式重建成功后才保留新 Schema 与键配置；初始化失败的重试从相同旧状态重新推导，不会重复映射循环改名。具有共享物理目标标识的连接器若接受缺少 `changeAfter` 的事件，应自行实现运行态推导；StarRocks 已保留该兼容路径，本说明不增加平台可选目标类型。

## Options

|          name           | type   | required | default value | Description                                                                                                           |
|:-----------------------:|--------|----------|---------------|-----------------------------------------------------------------------------------------------------------------------|
|      convert_case       | enum   | no       |               | The case conversion type. The options can be `UPPER`, `LOWER`                                                         |
|         prefix          | string | no       |               | The prefix to be added to the field name                                                                              |
|         suffix          | string | no       |               | The suffix to be added to the field name                                                                              |
| replacements_with_regex | array  | no       |               | The array of replacement rules. Each rule is a map with `replace_from`, `replace_to`, and optional `is_regex` (default `true`). When `is_regex=false`, `replace_from` is treated as an exact field name (full match). |
|        specific         | array  | no       |               | Specific rename rules. Each rule is a map with `field_name` and `target_name`. When matched, it will rename the field directly and skip other rename rules. |

## Examples

### Convert field to uppercase

```
env {
    parallelism = 1
    job.mode = "STREAMING"
}

source {
    MySQL-CDC {
        plugin_output = "customers_mysql_cdc"
        
        username = "root"
        password = "123456"
        table-names = ["source.user_shop", "source.user_order"]
        url = "jdbc:mysql://localhost:3306/source"
    }
}

transform {
  FieldRename {
    plugin_input = "customers_mysql_cdc"
    plugin_output = "trans_result"
    
    convert_case = "UPPER"
    prefix = "F_"
    suffix = "_S"
    replacements_with_regex = [
      {
        replace_from = "create_time"
        replace_to = "SOURCE_CREATE_TIME"
      }
    ]
  }
}

sink {
  Jdbc {
    plugin_input = "trans_result"
    
    driver="oracle.jdbc.OracleDriver"
    url="jdbc:oracle:thin:@oracle-host:1521/ORCLCDB"
    user="myuser"
    password="mypwd"
    
    generate_sink_sql = true
    database = "ORCLCDB"
    table = "${database_name}.${table_name}"
    primary_keys = ["${primary_key}"]
    
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
  }
}
```

### Rename specific fields

```
transform {
  FieldRename {
    plugin_input = "input"
    plugin_output = "output"

    specific = [
      { field_name = "InvoiceNum", target_name = "invoice_num" }
    ]
  }
}
```

### Convert field name to lowercase

```
env {
    parallelism = 1
    job.mode = "STREAMING"
}

source {
  Oracle-CDC {
    plugin_output = "customers_oracle_cdc"
    
    url = "jdbc:oracle:thin:@localhost:1521/ORCLCDB"
    username = "dbzuser"
    password = "dbz"
    database-names = ["ORCLCDB"]
    schema-names = ["DEBEZIUM"]
    table-names = ["SOURCE.USER_SHOP", "SOURCE.USER_ORDER"]
  }
}

transform {
  FieldRename {
    plugin_input = "customers_oracle_cdc"
    plugin_output = "trans_result"
    
    convert_case = "LOWER"
    prefix = "f_"
    suffix = "_s"
    replacements_with_regex = [
      {
        replace_from = "CREATE_TIME"
        replace_to = "source_create_time"
      }
    ]
  }
}

sink {
  Jdbc {
    plugin_input = "trans_result"
    
    url = "jdbc:mysql://localhost:3306/test"
    driver = "com.mysql.cj.jdbc.Driver"
    user = "st_user_sink"
    password = "mysqlpw"
    
    generate_sink_sql = true
    database = "${schema_name}"
    table = "${table_name}"
    primary_keys = ["${primary_key}"]
    
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
  }
}
```
