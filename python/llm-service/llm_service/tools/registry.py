"""
Tool Registry - Dynamic tool discovery and management
tool registry——动态 tool 发现与管理
"""

# ══════════════════════════════════════════════════════════════════
# [CH03][导读] registry 是工具世界的字典，不是调度器：它只回答名字对应哪个类。
#  1. 角色：维护 name→class 映射、category→names 反向索引、name→singleton instance 缓存，并提供 schema 的按名查询出口。
#  2. 前置：读过 tools/base.py 的 Tool 抽象基类；知道 Python 的类对象与实例的区别即可。
#  3. 读完应能回答：注册时会不会执行工具构造函数？同名工具冲突会怎样？查不到工具时调用方拿到的到底是什么？
#  4. 去向：先看 register 的副作用，再看 get_tool_schema 的 None 语义，最后回到 api/agent.py 看它如何被当作白名单真源使用。
# ══════════════════════════════════════════════════════════════════
import importlib
import inspect
import logging
import os
from pathlib import Path

from .base import Tool, ToolMetadata

logger = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════════════
# [CH29][导读] 工具怎么被登记、怎么被分类、危险标记在哪一步起作用，答案都在这个小文件里。
#   1. 角色：名字到类的映射、分类到名字的反向索引、以及按条件筛出一批工具名。
#   2. 必看：注册时的实例化时机、分类索引怎么建、以及危险工具在哪个函数里被排除。
#   3. 可跳过：注销与自动发现两段，生产启动走的是显式清单，这两条路都不在主干上。
#   4. 上下游：上游是启动时的类清单，下游是所有按分类取工具、按条件筛工具的调用方。
# ══════════════════════════════════════════════════════════════════
class ToolRegistry:
    """
    Central registry for all available tools.
    Supports dynamic loading and discovery.
    所有可用 tool 的中央 registry。
    支持动态加载与发现。
    """

    def __init__(self):
        self._tools: dict[str, type[Tool]] = {}
        self._instances: dict[str, Tool] = {}
        self._categories: dict[str, list[str]] = {}

    # ══════════════════════════════════════════════════════════════════
    # [CH03][★核心] 注册动作用一个临时实例换 metadata，随即丢弃它；真正的实例在首次取用时才诞生。
    #  1. 责任边界：register 只校验子类合法性与重名，按 metadata.category 建索引；不碰参数、不生成 schema、不做任何执行。
    #  2. 状态落点：类存一份、单例实例存另一份；get_tool 首次调用才实例化并永久缓存，于是每个工具的 rate-limit 计数器是进程内共享状态，多副本之间不共享。
    #  3. 字段变形：临时实例被丢弃意味着构造函数会执行两次，任何在 __init__ 里做的注册、连接、读文件都会发生两遍。
    #  4. 冲突策略：同名二次注册直接抛错，除非显式 override；startup 循环吞掉异常，外部表现为工具少了一个。
    # ══════════════════════════════════════════════════════════════════
    def register(self, tool_class: type[Tool], override: bool = False) -> None:
        """
        Register a tool class
        注册 tool 类

        Args:
            tool_class: The Tool class to register
                要注册的 Tool 类
            override: Whether to override existing tool with same name
                是否覆盖同名 tool
        """
        if not issubclass(tool_class, Tool):
            raise TypeError(f"{tool_class} must be a subclass of Tool")

        # Create temporary instance to get metadata
        # 创建临时实例以获取 metadata
        temp_instance = tool_class()
        metadata = temp_instance.metadata

        if metadata.name in self._tools and not override:
            raise ValueError(f"Tool '{metadata.name}' is already registered")

        self._tools[metadata.name] = tool_class

        # Update category index
        # 更新分类索引
        if metadata.category not in self._categories:
            self._categories[metadata.category] = []
        if metadata.name not in self._categories[metadata.category]:
            # ══════════════════════════════════════════════════════════════════
            # [CH29][→下一站] 分类索引是「整组授予、整组收回」的抓手：按文件这一类可以一次拿到全部文件工具。
            #   1. 下一站：python/llm-service/llm_service/tools/builtin/file_ops.py :: FileReadTool._execute_impl ｜ 跨边界字段变化：分类字符串变成候选池里的工具名，再落到 file_read 的路径与 offset/limit。
            #   2. 观察点：清单里写的是类名、注册后对外的是另一个名字，任何按名字做白名单的地方都必须用后者，用错就是静默少一个工具。
            # ══════════════════════════════════════════════════════════════════
            self._categories[metadata.category].append(metadata.name)

        logger.info(f"Registered tool: {metadata.name} (category: {metadata.category})")

    # ══════════════════════════════════════════════════════════════════
    # [CH29][跳过] 注销与自动发现两段跳过，生产启动路径都不经过它们。
    #   1. 注销没有调用方；自动发现按目录递归导入，只在测试与插件场景用，重名会被注册拦住并降级成一条调试日志。
    # ══════════════════════════════════════════════════════════════════
    def unregister(self, tool_name: str) -> None:
        """Unregister a tool
        注销 tool"""
        if tool_name in self._tools:
            tool_class = self._tools[tool_name]
            temp_instance = tool_class()
            category = temp_instance.metadata.category

            del self._tools[tool_name]
            if tool_name in self._instances:
                del self._instances[tool_name]

            # Update category index
            # 更新分类索引
            if category in self._categories:
                self._categories[category].remove(tool_name)
                if not self._categories[category]:
                    del self._categories[category]

            logger.info(f"Unregistered tool: {tool_name}")

    def get_tool(self, name: str) -> Tool | None:
        """
        Get a tool instance by name.
        Uses singleton pattern - returns same instance for same tool.
        按名称获取 tool 实例。
        使用 singleton pattern——同一 tool 返回同一实例。
        """
        if name not in self._tools:
            return None

        if name not in self._instances:
            self._instances[name] = self._tools[name]()

        return self._instances[name]

    def list_tools(self) -> list[str]:
        """List all registered tool names"""
        return list(self._tools.keys())

    def list_categories(self) -> list[str]:
        """List all tool categories"""
        return list(self._categories.keys())

    def list_tools_by_category(self, category: str) -> list[str]:
        """List tools in a specific category"""
        return self._categories.get(category, [])

    def get_tool_metadata(self, name: str) -> ToolMetadata | None:
        """Get metadata for a tool"""
        tool = self.get_tool(name)
        return tool.metadata if tool else None

    # ══════════════════════════════════════════════════════════════════
    # [CH03][★核心] schema 的取用是查表，查不到返回 None，而所有调用方对 None 的处理都是 continue。
    #  1. 责任边界：registry 不做任何 schema 变换，原样转发 Tool.get_schema() 的 dict；真正的协议变形在 api/agent.py 的 function 封装与各 provider 的转换器里。
    #  2. 静默语义：名字拼错或工具未注册 → None → 上送模型的 tools 数组少一项，没有异常、没有 4xx，模型只是恰好不会用这个工具。
    #  3. 与白名单的关系：未知名字先在 api/agent.py 与可用集合求交集时被剔除，走到这里本不该为 None——两层兜底都站在静默丢弃这一侧。
    #  4. 落点：每次调用现算，无缓存；缓存发生在上层 provider 的 tools 冻结逻辑里，因此改一处 description 会打掉 Anthropic 的 tools 缓存前缀。
    # ══════════════════════════════════════════════════════════════════
    def get_tool_schema(self, name: str) -> dict | None:
        """Get JSON schema for a tool"""
        tool = self.get_tool(name)
        return tool.get_schema() if tool else None

    def get_all_schemas(self) -> list[dict]:
        """Get schemas for all registered tools"""
        schemas = []
        for name in self._tools:
            tool = self.get_tool(name)
            if tool:
                schemas.append(tool.get_schema())
        return schemas

    def discover_tools(self, package_path: str) -> int:
        """
        Dynamically discover and register tools from a package.
        从包中动态发现并注册 tool。

        Args:
            package_path: Path to package containing tool modules
                包含 tool 模块的包路径

        Returns:
            Number of tools discovered and registered
            发现并注册的 tool 数量
        """
        discovered_count = 0

        # Convert to Path object
        # 转换为 Path 对象
        path = Path(package_path)

        if not path.exists():
            logger.warning(f"Tool package path does not exist: {package_path}")
            return 0

        # Find all Python files
        # 查找所有 Python 文件
        # ══════════════════════════════════════════════════════════════════
        # [CH03][跳过] 按目录 rglob 的自动发现机制，生产启动路径并未使用。
        #  1. startup 走的是显式类清单，这段只在测试或插件场景被调用；跳过它不影响理解工具如何进入系统。
        #  2. 唯一值得记的点：它按文件路径反推模块名再 import，重名工具会被 register 拦住并降级成 debug 日志，不报错。
        # ══════════════════════════════════════════════════════════════════
        for py_file in path.rglob("*.py"):
            if py_file.name.startswith("_"):
                continue

            # Convert file path to module name
            # 将文件路径转换为模块名
            relative_path = py_file.relative_to(path.parent)
            module_name = str(relative_path.with_suffix("")).replace(os.sep, ".")

            try:
                # Import the module
                # 导入模块
                module = importlib.import_module(module_name)

                # Find all Tool subclasses in the module
                # 查找模块中的所有 Tool 子类
                for name, obj in inspect.getmembers(module):
                    if (
                        inspect.isclass(obj)
                        and issubclass(obj, Tool)
                        and obj is not Tool
                    ):
                        try:
                            self.register(obj)
                            discovered_count += 1
                        except ValueError as e:
                            # Tool might already be registered
                            # tool 可能已注册
                            logger.debug(f"Could not register {name}: {e}")
                        except Exception as e:
                            logger.error(f"Error registering {name}: {e}")

            except ImportError as e:
                logger.error(f"Could not import module {module_name}: {e}")
            except Exception as e:
                logger.error(f"Error processing module {module_name}: {e}")

        logger.info(f"Discovered {discovered_count} tools from {package_path}")
        return discovered_count

    def filter_tools_for_agent(
        self,
        categories: list[str] | None = None,
        exclude_dangerous: bool = True,
        max_cost: float | None = None,
    ) -> list[str]:
        """
        Filter tools based on agent requirements.
        按 agent 需求过滤 tool。

        Args:
            categories: Only include tools from these categories
                仅包含这些分类中的 tool
            exclude_dangerous: Whether to exclude dangerous tools
                是否排除危险 tool
            max_cost: Maximum cost per use
                单次使用最高成本

        Returns:
            List of tool names that match criteria
            符合条件 tool 的名称列表
        """
        filtered = []

        for name, tool_class in self._tools.items():
            tool = self.get_tool(name)
            if not tool:
                continue

            metadata = tool.metadata

            # Category filter
            # 分类过滤
            if categories and metadata.category not in categories:
                continue

            # Danger filter
            # 危险 tool 过滤
            # ══════════════════════════════════════════════════════════════════
            # [CH29][★核心] 危险标记只在一个地方被读：筛候选池的时候，默认把带标记的工具整个排除。
            #   1. 写文件、改文件、删文件三个工具都带着这个标记，所以「默认排除危险工具」等于默认把改代码的能力整组拿掉。
            #   2. 收益是安全默认：不特别声明就拿到一个只读的工具集，想放开必须显式传参。
            #   3. 代价是这个标记不产生任何运行时拦截：工具一旦进了候选池，调用时没有二次确认，也没有「这次写入要批准」的机制。
            #   4. 所以要判断一个部署到底能不能改文件，得看两件事：谁调用了筛选、传了什么参数，以及白名单是不是直接取自全集。
            # ══════════════════════════════════════════════════════════════════
            if exclude_dangerous and metadata.dangerous:
                continue

            # Cost filter
            # 成本过滤
            if max_cost is not None and metadata.cost_per_use > max_cost:
                continue

            filtered.append(name)

        return filtered

    def filter_tools_by_task_type(
        self,
        task_type: str,
        allowed_tools: list[str] | None = None,
        max_tools: int = 5,
    ) -> list[str]:
        """
        Filter and limit tools based on task type for better LLM tool selection.
        按 task 类型过滤并限制 tool 数量，以便 LLM 更好地选择 tool。

        This prevents overwhelming the LLM with too many tools, which can cause
        choice paralysis and incorrect tool selection.
        这可避免过多 tool 让 LLM 不堪重负，从而导致选择困难或选错 tool。

        Args:
            task_type: Type of task (research, coding, analysis, browser, general)
                task 类型（research、coding、analysis、browser、general）
            allowed_tools: Base list of allowed tools to filter from (None = all tools)
                用于过滤的允许 tool 基础列表（None 表示全部 tool）
            max_tools: Maximum number of tools to return (default 5)
                返回 tool 数量上限（默认 5）

        Returns:
            List of tool names most relevant to the task type, limited to max_tools
            与 task 类型最相关的 tool 名称列表，数量不超过 max_tools
        """
        # Define task type to category mappings with priority order
        # 定义 task 类型到分类的映射，按优先级排序
        TASK_CATEGORY_MAP = {
            "research": ["search", "retrieval"],
            "coding": ["code", "file"],
            "analysis": ["calculation", "code"],
            "browser": ["browser"],
            "file": ["file"],
            "general": ["search", "retrieval", "calculation"],
        }

        # Core tools that should be prioritized for each task type
        # 每种 task 类型应优先选择的核心 tool
        TASK_CORE_TOOLS = {
            "research": ["web_search", "web_fetch", "web_subpage_fetch", "x_search"],
            "coding": ["python_executor", "file_read", "file_write", "file_edit"],
            "analysis": ["calculator", "advanced_calculator", "python_executor"],
            "browser": ["browser"],
            "file": ["file_read", "file_write", "file_edit", "file_list", "file_search"],
            "general": ["web_search", "calculator", "file_read", "file_write"],
        }

        # Get base tools to filter from
        # 获取用于过滤的基础 tool 集合
        base_tools = set(allowed_tools) if allowed_tools else set(self.list_tools())

        # Get categories and core tools for this task type
        # 获取该 task 类型的分类与核心 tool
        categories = TASK_CATEGORY_MAP.get(task_type, TASK_CATEGORY_MAP["general"])
        core_tools = TASK_CORE_TOOLS.get(task_type, TASK_CORE_TOOLS["general"])

        result = []

        # First: Add core tools that are in base_tools
        # 第一步：加入 base_tools 中的核心 tool
        for tool_name in core_tools:
            if tool_name in base_tools and tool_name not in result:
                result.append(tool_name)
                if len(result) >= max_tools:
                    break

        # Second: Add category-matching tools
        # 第二步：加入匹配分类的 tool
        if len(result) < max_tools:
            for category in categories:
                category_tools = self.list_tools_by_category(category)
                for tool_name in category_tools:
                    if tool_name in base_tools and tool_name not in result:
                        result.append(tool_name)
                        if len(result) >= max_tools:
                            break
                if len(result) >= max_tools:
                    break

        # Third: Fill remaining slots with other allowed tools
        # 第三步：用其他允许的 tool 填满剩余名额
        if len(result) < max_tools:
            for tool_name in base_tools:
                if tool_name not in result:
                    # Skip dangerous tools in general filling
                    # 通用填充时跳过危险 tool
                    tool = self.get_tool(tool_name)
                    if tool and not tool.metadata.dangerous:
                        result.append(tool_name)
                        if len(result) >= max_tools:
                            break

        logger.debug(f"Filtered tools for task_type={task_type}: {result} (from {len(base_tools)} available)")
        return result

    def __repr__(self) -> str:
        return f"<ToolRegistry: {len(self._tools)} tools in {len(self._categories)} categories>"


# Global registry singleton
# 全局 registry 单例
_global_registry = None


def get_registry() -> ToolRegistry:
    """Get the global tool registry singleton
    获取全局 tool registry 单例"""
    global _global_registry
    if _global_registry is None:
        _global_registry = ToolRegistry()
    return _global_registry
