一台机器多个流程的情况下，文件怎么管理。用一个venv还是每个文件夹一个venv


# 进度
[x] 客户端一键部署。自带python环境和prefect。
[x] 输入框增加标签提示。
[x] woker pool应为下拉框，并且每次下拉会从prefect获取可用的worker pool。
[x] 支持第三方库调用。比如playwright。
[ ] 增加bat或者ps1，一键启动runtime里的prefect服务，我是这样启动的 $env:PREFECT_SERVER_API_HOST = "0.0.0.0"
prefect server start
[ ] 部署去掉文件分发功能，暂时不需要
[ ] 失败截图。
[ ] 失败、完成回调，可填飞书webhook。
[ ] 启动远程监控，不可操作，防止误触。