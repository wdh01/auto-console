# 进度

[x] 客户端一键部署。自带python环境和prefect。
[x] 输入框增加标签提示。
[x] woker pool应为下拉框，并且每次下拉会从prefect获取可用的worker pool。
[x] 支持第三方库调用。比如playwright。
[x] 增加bat或者ps1，一键启动runtime里的prefect服务.
[x] 失败截图。
[ ] 失败、完成回调，可填飞书webhook。
[x] 启动远程监控，不可操作，防止误触。
[x] 改为postgresql

[x]增加指定路径日志文件读取（读写是否可以同时运行）
1、D:\Code\AutoConsole\runtime\python\python.exe -m pip install "prefect[postgresql]"
2、用pgadmin创建数据库prefect
3、D:\Code\AutoConsole\runtime\python\python.exe -m prefect config set PREFECT_SERVER_DATABASE_CONNECTION_URL="postgresql+asyncpg://postgres:654321@localhost:5432/prefect"