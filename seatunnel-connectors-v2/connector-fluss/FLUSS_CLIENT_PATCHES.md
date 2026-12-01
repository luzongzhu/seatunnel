# Fluss Client 1.0 生命周期修补

本模块适配 Fluss 1.0，保留固定官方 SDK 的五个源码修补类。原始 ASF 许可头保留，
不从平台管理 SDK 导入代码，不使用反射提取私有资源，也不按线程名称终止线程。

固定输入见 `fluss-client-patches.json`。官方 Client JAR 的 SHA-256 为
`a73101b243277f618f0acfd8a38eb31635f9cb903c040168809d480f575654c0`，
Client sources JAR 的 SHA-256 为
`37ea60d4a3866650b01ecc94c85165684e62027a2e6140e6e47bfc7de4766d00`。
`NettyClient` 来自同版本官方 `fluss-rpc` sources，其余四类来自 Client sources。

| 固定类 | 修补原因 |
|---|---|
| `FlussConnection` | 构造失败回收已分配 RPC/Metrics；关闭逐项尝试并保留异常；管理 Admin；读取表结构有界且可中断 |
| `FlussAdmin` | offset 查询中的同步表结构等待最多30秒，保留中断及原始原因 |
| `WriterClient` | 部分初始化清理不覆盖原配置异常；Metrics 在配置解析前建立所有权 |
| `LogScannerImpl` | 构造后半段失败时关闭已创建的 Fetcher、下载线程及 Metrics |
| `NettyClient` | 认证初始化失败终止 EventLoopGroup；连接关闭失败仍关闭其余连接，关闭失败明确上抛 |

POM 只排除官方 JAR 中的这五个对应 `.class`，其他 SDK class 和 SPI 继续使用官方字节。
不要扩大为整个包的排除，也不要把平台的 Client/Bridge 放进连接器或引擎 `lib/`。

Sink 监听异步 append/upsert/delete 的结果，只保存首个异常；后续写入及检查点均失败。
不逐行阻塞、不保存无限 Future 列表。关闭时间沿用 `client.request-timeout`；Source 的直接
Admin 等待也使用该预算，SDK offset 同步元数据阶段另有30秒上限。

受影响测试为 `FlussSinkWriterTest` 和 `FlussClientLifecycleTest`，包含实际 Admin 刷新线程、
实际 scanner 下载线程、Netty 线程组的终止断言。测试仅在边界替代网络和外部 Metrics，
不能把测试 JVM 退出当作资源已释放。

正式3.1.0候选构建入口在关联平台仓库 `docker/seatunnel-3.1.0/build-fluss-connector.py`。
构建输出包含源码 hash、候选 SHA、官方参考 SHA 以及 `fluss-patches.json`。
发行目录检查必须同时提供 `--fluss-client` 和 `--fluss-patches`：只允许声明的精确五个
class/hash，其余官方字节逐项一致，禁止未声明新增 SDK 类及外置重复类。

本修补不改变配置名、表列顺序、CDC 行种类或 Source 位点结构，不承诺跨版本状态恢复。
候选仍需同源更新 Server/Worker 后验证真实写入、检查点及 Coordinator 切主恢复。
