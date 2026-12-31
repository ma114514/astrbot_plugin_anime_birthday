# 角色生日

查询动漫、Galgame 和二次元游戏角色的生日，按会话订阅每日提醒。日期和推送时间都用北京时间。

## 安装与订阅

1. 在 AstrBot 的插件页上传 [v1.1.0 安装包](https://github.com/ma114514/astrbot_plugin_anime_birthday/releases/download/v1.1.0/astrbot_plugin_anime_birthday_v1.1.0.zip)，也可通过[仓库地址](https://github.com/ma114514/astrbot_plugin_anime_birthday)安装。
2. 在目标群聊或私聊发送 `/今日生日` 查询。管理员可用 `/生日测试` 在当前会话预览推送。
3. 在需要提醒的每个会话分别发送 `/生日订阅 全部` 或 `/生日订阅 番剧` 等指令。默认每天 08:00 发送。当天已过推送时间时，新订阅可能立即收到消息。

手动安装时，在 AstrBot 的 `data/plugins` 目录执行 `git clone https://github.com/ma114514/astrbot_plugin_anime_birthday.git`，并在 AstrBot 的 Python 环境中运行 `python -m pip install -r astrbot_plugin_anime_birthday/requirements.txt`，然后重载插件。宿主还需支持向目标会话主动发送消息。

## 查询

所有人可用。日期可写成 `3月8日`、`3-8` 或 `3/8`，支持 `2月29日`。省略类型时查询全部。

| 指令 | 作用 |
| --- | --- |
| `/今日生日` | 查询今天的角色生日 |
| `/今日生日 番剧` | 只看今天的番剧角色 |
| `/生日查询 3月8日` | 查询指定日期 |
| `/生日查询 3-8 游戏` | 按日期和类型筛选 |

| 类型 | 可用写法 |
| --- | --- |
| Galgame | `gal`、`galgame`、`美少女游戏` |
| 二次元游戏 | `游戏`、`手游`、`二次元游戏`、`game` |
| 番剧 | `番剧`、`动画`、`动漫`、`anime` |
| 全部 | `全部`、`都`、`all` |

## 订阅和测试

以下指令默认限 AstrBot 管理员使用。关闭 `admin_only` 后，普通用户也可管理订阅、查看订阅列表、预览推送和操作缓存。**全量测试始终仅限管理员。**

| 指令 | 作用 |
| --- | --- |
| `/生日订阅 gal` | 订阅或更改当前会话的类型，可选上表任一类型 |
| `/生日退订` | 取消当前会话订阅，删除这项订阅的推送记录 |
| `/生日订阅列表` | 查看会话、订阅类型、当天投递状态及下次重试时间 |
| `/生日测试` | 只在当前会话预览今天的消息，使用该会话的订阅类型，未订阅时展示全部类型 |
| `/生日全量测试` | 立即向所有订阅会话各发送一次，包括今天已发送或待确认的会话 |
| `/生日缓存` | 查看日期数、角色数、作品数及数据库大小 |
| `/生日刷新` | 请求更新今天的数据，追加日期可更新指定日期，如 `/生日刷新 3月8日` |

两种测试都不会消耗、重置或替代每日自动推送次数。预览使用当前会话的回复通道。需要核对主动发送权限时，请检查平台日志和实际会话记录。

## 自动推送与重试

每个订阅会话独立计算。重载插件、重启 AstrBot 或更改订阅类型都保留当天的成功记录、失败次数和重试时间。启动时已过设定时间的会话按以下规则处理。

| 当天状态 | 处理方式 |
| --- | --- |
| 尚未尝试 | 自动补发。抓取期间退订或跨过北京时间零点会停止发送原消息。 |
| 抓取或组装消息失败、平台明确拒绝 | 从失败时起等待 10 分钟后重试，连同首次每天最多 3 次。次日到设定时间重新开始。 |
| 发送成功 | 当天不再自动发送。 |
| 待确认 | 超时、平台回执不明或发送中断时，当天不再自动发送。请先核对会话历史，缺少内容时可在该会话用 `/生日测试` 查看。 |

插件会在调用平台前写入发送标记。如果进程恰好在标记写入后、调用平台前被强行终止，重启后也会保留待确认状态，可能漏发一次。

## 配置

在 AstrBot 插件页保存配置后重载插件。下列时间均按北京时间计算。

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `send_hour` | 8 | 推送小时，0～23 |
| `send_minute` | 0 | 推送分钟，0～59 |
| `max_characters` | 30 | 文本中每组最多展示人数，1～200 |
| `only_with_origin` | true | 隐藏无法识别出处的角色 |
| `use_forward` | false | QQ 的 aiocqhttp 接入超过文本人数上限时使用合并转发 |
| `max_forward_characters` | 100 | 合并转发的角色人数上限，1～200 |
| `admin_only` | true | 限制订阅管理、预览、列表和缓存操作 |
| `birthday_cache_days` | 30 | 生日缓存有效天数，1～3650 |
| `work_cache_days` | 180 | 作品分类缓存有效天数，1～3650 |
| `memory_cache_days` | 8 | 内存保留的日期数，1～31 |
| `request_interval_ms` | 500 | 请求最小间隔，500～10000 毫秒，串行访问 |
| `request_timeout` | 20 | 单次请求超时，5～120 秒 |

## 数据与排错

角色生日和作品信息来自[萌娘百科](https://zh.moegirl.org.cn/)，作品分类取决于页面内容。插件与该站无隶属关系。默认隐藏无法识别出处的角色，可关闭 `only_with_origin` 查看。

订阅、自动推送记录及缓存保存在 `data/plugin_data/astrbot_plugin_anime_birthday/birthdays.sqlite3`。更新或重装时请保留该文件。插件按需读取日期，缓存过期且更新失败时优先返回已保存的数据并提示。访问受限时请稍后再试，或检查 AstrBot 所在设备能否访问数据源。

## 开发验证

在仓库根目录运行。使用 Python 3.12 和可导入 AstrBot 的隔离环境。宿主集成在 AstrBot 4.29.4 和 4.30.4 上验证，使用临时数据库和模拟 OneBot 对端。最后一条命令匿名读取当天的公开分类，最多抽查一个角色及其作品。

```sh
python -m pip install -r requirements.txt
python -m pip install ruff PyYAML
python -m pip check
python -m unittest discover -s tests -v
python -m ruff check .
python -m ruff format --check .
python -m compileall -q .
python build.py
python -m zipfile -t ../astrbot_plugin_anime_birthday_v1.1.0.zip
python tests/integration_astrbot.py ../astrbot_plugin_anime_birthday_v1.1.0.zip
python tests/check_source.py
```

本插件采用 [MIT 许可证](LICENSE)。
