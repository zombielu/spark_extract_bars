# Tick to 1-Minute OHLCV Bar (PySpark)

This project converts tick-level trading data stored in Parquet format into 1-minute OHLCV bars using PySpark, and writes the aggregated results back to S3 partitioned by date.

--- 

### Features

- Reads tick data from an S3 Parquet directory

- Converts high-precision integer prices into normal price values

- Parses ISO-8601 timestamps with timezone (Z)

- Aggregates tick data into 1-minute OHLCV bars

- Outputs data partitioned by year/month/day for efficient querying

- Designed for large datasets (Spark-native, distributed)
---
### Input Data Assumptions

The input Parquet files (under s3://ES/raw_silver/) contain at least the following columns:
```| Column   | Type     | Description                                                |
| -------- | -------- | ---------------------------------------------------------- |
| ts_event | string   | ISO-8601 timestamp (e.g. `2018-04-01T22:00:00.001629058Z`) |
| price    | long/int | Price scaled by `1e7`                                      |
| size     | long/int | Trade size / volume                                        |
```

### Output Schema (1-Minute Bars)

```commandline
| Column | Description                              |
| ------ | ---------------------------------------- |
| t      | Minute timestamp (`yyyy-MM-dd HH:mm:00`) |
| open   | First price in the minute                |
| high   | Max price in the minute                  |
| low    | Min price in the minute                  |
| close  | Last price in the minute                 |
| volume | Sum of trade sizes                       |
| year   | Year partition                           |
| month  | Month partition                          |
| day    | Day partition                            |

```
#### Environment and installation summary

1. Python3.11 或 3.10 是让你当前 PySpark 4.1.1 正常工作的最佳选择。Python3.12，3.13，3.14都有大量社区错误报告。
因此建立python3.11的虚拟环境。
```
poetry env use python3.11
```

2. Spark 4.1.1 的 jar 文件是用 Java 17 编译的，因此需要确认：
```
java -version
# 应该显示 java 17
```

如果不是，需要

1. 安装JAVA-17
```
brew install openjdk@17
```

2. 执行 Homebrew 提示的命令，把 openjdk@17 注册到系统：这一步完成后，macOS 才能识别 Java 17
```
sudo ln -sfn /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk /Library/Java/JavaVirtualMachines/openjdk-17.jdk
```

3. 配置环境变量（zsh）
```
echo 'export JAVA_HOME=$(/usr/libexec/java_home -v 17)' >> ~/.zshrc
echo 'export PATH="$JAVA_HOME/bin:$PATH"' >> ~/.zshrc
source ~/.zshrc
```