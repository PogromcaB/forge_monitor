import os
import time
import asyncio
import logging
import aiohttp
import io
import discord
from discord import app_commands
from discord.ext import commands
from dotenv import load_dotenv
from typing import Optional, Dict, Any, List, Tuple, Set
import aiosqlite
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

# --- ロギング設定 ---
# 動作状況を詳細に記録することで、デバッグと運用の透明性を高めます
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s'
)
logger = logging.getLogger('HypixelForgeBot')

load_dotenv()

# --- 定数定義 ---
HYPIXEL_BASE_URL = "https://api.hypixel.net/v2"
MOJANG_API_URL = "https://api.mojang.com/users/profiles/minecraft"

class HypixelAPIClient:
    """
    Hypixel APIとの通信を専門に管理するクラスです。
    """
    def __init__(self, api_key: str, session: Optional[aiohttp.ClientSession] = None):
        self.api_key = api_key
        self.headers = {"API-Key": api_key} if api_key else {}
        self.session = session

    @retry(reraise=True, stop=stop_after_attempt(4), wait=wait_exponential(multiplier=1, min=1, max=10), retry=retry_if_exception_type(Exception))
    async def _get_json_with_retry(self, url: str, headers: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        """tenacity を用いた再試行付きの GET 実行。例外は上位へ伝搬される。

        tenacity のデコレータで最大4回まで指数バックオフで再試行します。
        """
        headers = headers or {}
        merged = {**self.headers, **headers}
        if not self.session:
            raise RuntimeError("HTTP セッションが初期化されていません")
        async with self.session.get(url, headers=merged) as resp:
            resp.raise_for_status()
            return await resp.json()

    async def fetch_skyblock_election(self) -> Dict[str, Any]:
        """市長選挙および現在の市長情報を取得します（非同期）。"""
        url = f"{HYPIXEL_BASE_URL}/resources/skyblock/election"
        return await self._get_json_with_retry(url)

    async def fetch_player_profiles(self, uuid: str) -> Dict[str, Any]:
        """指定されたUUIDのプレイヤーのSkyBlockプロフィール一覧を取得します（非同期）。"""
        url = f"{HYPIXEL_BASE_URL}/skyblock/profiles?uuid={uuid}"
        return await self._get_json_with_retry(url)

class DataStorage:
    """
    aiosqlite を使った非同期のユーザー紐づけ管理。
    DBファイルは環境変数 `DB_PATH` で指定できます（未指定時は同ディレクトリに `forge_bot.db` を作成）。
    setup_hook 内で `await DataStorage.create(path)` で初期化してください。
    """
    def __init__(self, conn: aiosqlite.Connection):
        self._conn = conn

    @classmethod
    async def create(cls, db_path: Optional[str] = None) -> "DataStorage":
        if db_path is None:
            base_dir = os.path.dirname(os.path.abspath(__file__))
            db_path = os.path.join(base_dir, "forge_bot.db")

        conn = await aiosqlite.connect(db_path)
        # 行をキーで取得できるようにする
        conn.row_factory = aiosqlite.Row

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS user_links (
                discord_id INTEGER PRIMARY KEY,
                mc_uuid TEXT NOT NULL
            )
            """
        )

        # 操作ログ: 誰がいつどんな操作を行ったか記録する
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS action_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                actor_id INTEGER NOT NULL,
                action TEXT NOT NULL,
                target_discord_id INTEGER,
                details TEXT,
                ts INTEGER NOT NULL
            )
            """
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                discord_id INTEGER NOT NULL,
                channel_id INTEGER NOT NULL,
                item_id TEXT,
                finish_ts INTEGER NOT NULL
            )
            """
        )

        await conn.commit()
        return cls(conn)

    async def link_user(self, discord_id: int, mc_uuid: str):
        try:
            await self._conn.execute("BEGIN")
            await self._conn.execute(
                "REPLACE INTO user_links (discord_id, mc_uuid) VALUES (?, ?)",
                (discord_id, mc_uuid),
            )
            await self._conn.commit()
        except Exception:
            await self._conn.rollback()
            logger.exception("ユーザの紐づけに失敗しました: %s -> %s", discord_id, mc_uuid)
            raise

    async def unlink_user(self, discord_id: int) -> bool:
        try:
            await self._conn.execute("BEGIN")
            await self._conn.execute(
                "DELETE FROM user_links WHERE discord_id = ?",
                (discord_id,)
            )
            await self._conn.commit()
            cur = await self._conn.execute("SELECT changes()")
            row = await cur.fetchone()
            return bool(row and row[0])
        except Exception:
            await self._conn.rollback()
            logger.exception("ユーザの紐づけ解除に失敗しました: %s", discord_id)
            raise

    async def list_all_links(self, limit: int = 100) -> List[Tuple[int, str]]:
        cur = await self._conn.execute(
            "SELECT discord_id, mc_uuid FROM user_links ORDER BY discord_id LIMIT ?",
            (limit,)
        )
        rows = await cur.fetchall()
        return [(r['discord_id'], r['mc_uuid']) for r in rows]

    async def get_uuid(self, discord_id: int) -> Optional[str]:
        cur = await self._conn.execute(
            "SELECT mc_uuid FROM user_links WHERE discord_id = ?",
            (discord_id,)
        )
        row = await cur.fetchone()
        return row['mc_uuid'] if row else None

    async def log_action(self, actor_id: int, action: str, target_discord_id: Optional[int] = None, details: Optional[str] = None):
        """管理ログを記録します（監査用）。失敗した場合は例外を投げます。"""
        ts = int(time.time())
        try:
            await self._conn.execute("BEGIN")
            await self._conn.execute(
                "INSERT INTO action_logs (actor_id, action, target_discord_id, details, ts) VALUES (?, ?, ?, ?, ?)",
                (actor_id, action, target_discord_id, details, ts),
            )
            await self._conn.commit()
        except Exception:
            await self._conn.rollback()
            logger.exception("操作ログの書き込みに失敗しました: %s (actor=%s)", action, actor_id)
            raise

    async def close(self):
        try:
            await self._conn.close()
        except Exception:
            pass

    # --- 予約済み通知の永続化 ---
    async def add_notification(self, discord_id: int, channel_id: int, item_id: Optional[str], finish_ts: int) -> int:
        cur = await self._conn.execute(
            "INSERT INTO notifications (discord_id, channel_id, item_id, finish_ts) VALUES (?, ?, ?, ?)",
            (discord_id, channel_id, item_id, finish_ts),
        )
        await self._conn.commit()
        return cur.lastrowid

    async def get_notification(self, notif_id: int) -> Optional[Dict[str, Any]]:
        cur = await self._conn.execute("SELECT id, discord_id, channel_id, item_id, finish_ts FROM notifications WHERE id = ?", (notif_id,))
        row = await cur.fetchone()
        return dict(row) if row else None

    async def remove_notification(self, notif_id: int):
        await self._conn.execute("DELETE FROM notifications WHERE id = ?", (notif_id,))
        await self._conn.commit()

    async def list_pending_notifications(self) -> List[Dict[str, Any]]:
        cur = await self._conn.execute("SELECT id, discord_id, channel_id, item_id, finish_ts FROM notifications")
        rows = await cur.fetchall()
        return [dict(r) for r in rows]

class ForgeManagerBot(commands.Bot):
    """
    Discord Bot本体の定義クラスです。
    """
    def __init__(self):
        intents = discord.Intents.default()
        super().__init__(command_prefix="!", intents=intents)
        self.api_client = HypixelAPIClient(os.getenv('HYPIXEL_API_KEY'))
        # 非同期初期化は setup_hook 内で行う
        self.storage: Optional[DataStorage] = None
        # 管理者IDセット（.env の ADMIN_IDS にカンマ区切りで指定）
        admin_env = os.getenv('ADMIN_IDS', '')
        try:
            self.admin_ids: Set[int] = set(int(x.strip()) for x in admin_env.split(',') if x.strip())
        except Exception:
            self.admin_ids = set()
        # aiohttp session とスケジュール管理
        self.session: Optional[aiohttp.ClientSession] = None
        self._scheduled_tasks: Dict[int, asyncio.Task] = {}
        # コマンドごとのクールダウン（秒）
        self._command_cooldowns: Dict[str, int] = {
            'link': 10,
            'forge': 3600,
            'mayor': 3600,
            'list': 2,
            'admin_list': 5,
            'admin_remove': 5,
            'notifications': 3,
            'remove_notification': 3,
            'undo_remove': 1,
        }
        # 最終使用時刻の記録: (user_id, command_name) -> ts
        self._last_command_ts: Dict[Tuple[int, str], int] = {}
        # 最近の削除を元に戻すための保存領域: user_id -> {'record': {...}, 'expires': ts}
        self._undo_store: Dict[int, Dict[str, Any]] = {}
        # 管理者による削除の確認待ち: actor_id -> {'discord_id': int, 'existed': str, 'expires': ts}
        self._pending_admin_removals: Dict[int, Dict[str, Any]] = {}

    async def setup_hook(self):
        """スラッシュコマンドの同期プロセスを実行します。"""
        logger.info("スラッシュコマンドを同期しています...")
        await self.tree.sync()
        logger.info("スラッシュコマンドを同期しました。")

        # aiohttp セッション初期化
        timeout = aiohttp.ClientTimeout(total=10)
        self.session = aiohttp.ClientSession(timeout=timeout)
        # APIクライアントにセッションを設定
        self.api_client.session = self.session

        # 非同期DBの初期化
        db_path = os.getenv('DB_PATH')
        try:
            self.storage = await DataStorage.create(db_path)
            logger.info(f"データストレージを初期化しました: {db_path or 'forge_bot.db'}")
        except aiosqlite.Error:
            logger.exception("DataStorage の初期化に失敗しました (aiosqlite error)")
        except Exception:
            logger.exception("DataStorage の初期化に失敗しました")

        # 起動時に永続化された通知を復元してスケジュール
        try:
            pending = await self.storage.list_pending_notifications()
            for row in pending:
                # 各行: id, discord_id, channel_id, item_id, finish_ts
                self._schedule_notification_from_record(row)
        except Exception:
            logger.exception("保留中の通知の復元に失敗しました")

    async def check_and_update_cooldown(self, user_id: int, command_name: str) -> int:
        """残りのクールダウン時間を秒で返します（許可されていれば0）。"""
        cooldown = self._command_cooldowns.get(command_name, 0)
        key = (user_id, command_name)
        now = int(time.time())
        last = self._last_command_ts.get(key, 0)
        if cooldown > 0 and now - last < cooldown:
            return cooldown - (now - last)
        self._last_command_ts[key] = now
        return 0

    async def close(self):
        # Bot 停止時にリソースをクリーンアップ
        # スケジュールされたタスクをキャンセルして完了を待つ
        tasks = list(self._scheduled_tasks.values())
        for t in tasks:
            try:
                t.cancel()
            except Exception:
                logger.debug("タスクのキャンセルに失敗しました", exc_info=True)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        try:
            if self.storage:
                await self.storage.close()
        except aiosqlite.Error:
            logger.exception("DataStorage のクローズ中に aiosqlite エラーが発生しました")
        except Exception:
            logger.exception("DataStorage のクローズ中にエラーが発生しました")
        try:
            if self.session:
                await self.session.close()
        except aiohttp.ClientError:
            logger.exception("aiohttp セッションのクローズ中にクライアントエラーが発生しました")
        except Exception:
            logger.exception("aiohttp セッションのクローズ中にエラーが発生しました")
        await super().close()

    def _schedule_notification_from_record(self, record: Dict[str, Any]):
        # 非同期タスクで動かすためにレコードをスケジュール
        notif_id = int(record['id'])
        discord_id = int(record['discord_id'])
        channel_id = int(record['channel_id'])
        item_id = record.get('item_id')
        finish_ts = int(record['finish_ts'])

        async def _runner():
            try:
                now = int(time.time())
                delay = max(0, finish_ts - now)
                await asyncio.sleep(delay)
                # チャンネル取得
                channel = self.get_channel(channel_id)
                if channel is None:
                    try:
                        channel = await self.fetch_channel(channel_id)
                    except Exception:
                        logger.exception("通知 %s のチャンネル %s の取得に失敗しました", notif_id, channel_id)
                        return
                member_mention = f"<@{discord_id}>"
                content = f"[通知] {member_mention} 依頼していた {item_id or 'アイテム'} がForgeで完成しました。"
                try:
                    await channel.send(content)
                except Exception:
                    logger.exception("通知 %s をチャンネル %s へ送信できませんでした", notif_id, channel_id)
                    # 送信に失敗した場合はレコードを残しておき、次の起動時/再スケジュールで再試行されるようにする
                    return
                # 送信成功ならレコードを削除
                try:
                    await self.storage.remove_notification(notif_id)
                except Exception:
                    logger.exception("通知レコード %s の削除に失敗しました", notif_id)
            finally:
                # タスク表から削除
                self._scheduled_tasks.pop(notif_id, None)

        task = asyncio.create_task(_runner())
        self._scheduled_tasks[notif_id] = task

bot = ForgeManagerBot()

# --- スラッシュコマンドの実装 ---

@bot.tree.command(
    name="link",
    description="MinecraftアカウントとDiscordアカウントを紐づけます"
)
@app_commands.describe(mc_name="登録するMinecraftのユーザー名")
async def link(interaction: discord.Interaction, mc_name: str):
    await interaction.response.defer(ephemeral=True)
    # 初期化ガード
    if not bot.session:
        await interaction.followup.send("[エラー] HTTP セッションが初期化されていません。", ephemeral=True)
        return
    if not bot.storage:
        await interaction.followup.send("[エラー] データストレージが初期化されていません。管理者にお問い合わせください。", ephemeral=True)
        return
    rem = await bot.check_and_update_cooldown(interaction.user.id, 'link')
    if rem > 0:
        await interaction.followup.send(f"コマンドはクールダウン中です。あと {rem} 秒お待ちください。", ephemeral=True)
        return
    try:
        # Mojang API 呼び出し
        try:
            async with bot.session.get(f"{MOJANG_API_URL}/{mc_name}") as res:
                res.raise_for_status()
                j = await res.json()
                uuid = j.get("id")
        except aiohttp.ClientResponseError:
            await interaction.followup.send(f"[エラー] プレイヤー '{mc_name}' の取得に失敗しました（Mojang API）。", ephemeral=True)
            logger.exception("Mojang API のレスポンスエラー: %s", mc_name)
            return
        except aiohttp.ClientError:
            await interaction.followup.send("[エラー] ネットワークエラーが発生しました。後でもう一度お試しください。", ephemeral=True)
            logger.exception("Mojang API のクライアントエラー: %s", mc_name)
            return

        if not uuid:
            await interaction.followup.send(f"[エラー] UUID を取得できませんでした: {mc_name}", ephemeral=True)
            logger.warning("Mojang レスポンスで UUID が見つかりません: %s -> %s", mc_name, j)
            return

        try:
            await bot.storage.link_user(interaction.user.id, uuid)
        except aiosqlite.Error:
            logger.exception("ユーザの紐づけに失敗しました (DB エラー): %s -> %s", interaction.user.id, uuid)
            await interaction.followup.send("[エラー] データベースエラーが発生しました。管理者にお問い合わせください。", ephemeral=True)
            return

        # 操作ログを記録
        try:
            await bot.storage.log_action(interaction.user.id, 'link', target_discord_id=interaction.user.id, details=uuid)
        except Exception:
            logger.exception("リンク操作のログ書き込みに失敗しました: %s", interaction.user.id)

        logger.info("紐づけ完了: %s -> %s", interaction.user.name, uuid)
        await interaction.followup.send(f"[完了] {mc_name} (UUID: {uuid}) を登録しました。解除するには /unlink を使用してください。", ephemeral=True)

    except Exception:
        logger.exception("リンク処理中に予期せぬエラーが発生しました: %s", interaction.user.id)
        await interaction.followup.send("[エラー] 登録処理中にエラーが発生しました。管理者にお問い合わせください。", ephemeral=True)

@bot.tree.command(
    name="mayor",
    description="現在のSkyBlock市長とバフ情報を表示します"
)
async def mayor(interaction: discord.Interaction):
    await interaction.response.defer()
    # 初期化ガード
    if not bot.session:
        await interaction.followup.send("[エラー] HTTP セッションが初期化されていません。")
        return
    if not bot.storage:
        # mayor は DB を使わないが storage がない場合は警告
        logger.debug("mayor コマンド実行時に storage が初期化されていません")
    rem = await bot.check_and_update_cooldown(interaction.user.id, 'mayor')
    if rem > 0:
        await interaction.followup.send(f"コマンドはクールダウン中です。あと {rem} 秒お待ちください。")
        return
    
    try:
        try:
            data = await bot.api_client.fetch_skyblock_election()
        except aiohttp.ClientError:
            await interaction.followup.send("[エラー] Hypixel API への接続に失敗しました。")
            logger.exception("Hypixel API への接続エラー (mayor コマンド)")
            return
        except asyncio.TimeoutError:
            await interaction.followup.send("[エラー] Hypixel API への接続がタイムアウトしました。")
            logger.exception("Hypixel API タイムアウト (mayor コマンド)")
            return

        if not data or not data.get("success"):
            await interaction.followup.send("[エラー] データの取得に失敗しました。")
            return

        current_mayor = data.get("mayor", {})
        name = current_mayor.get("name", "不明")
        perks = current_mayor.get("perks", [])

        embed = discord.Embed(
            title=f"現在のSkyBlock市長: {name}",
            color=discord.Color.blue(),
            timestamp=interaction.created_at
        )

        for perk in perks:
            p_name = perk.get("name", "該当なし")
            p_desc = perk.get("description", "説明はありません。")
            # 文字列をクリーンアップ
            clean_desc = p_desc.replace("<b>", "**").replace("</b>", "**").replace("<br>", "\n")
            embed.add_field(name=f"特典: {p_name}", value=clean_desc, inline=False)

        embed.set_footer(text="Hypixel API 管理システム")
        await interaction.followup.send(embed=embed)

    except Exception as e:
        logger.exception("mayor コマンド実行中にエラーが発生しました: %s", interaction.user.id if interaction.user else None)
        await interaction.followup.send("[エラー] 市長情報の取得中にエラーが発生しました。")


@bot.tree.command(
    name="help",
    description="このBotのコマンド一覧を表示します"
)
async def help_command(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)

    try:
        embed = discord.Embed(
            title="ヘルプ - ForgeManagerBot",
            color=discord.Color.green(),
            description="利用可能なコマンドの一覧と簡単な説明です。"
        )

        embed.add_field(name="/link <mc_name>", value="MinecraftアカウントをDiscordに紐づけます。例: /link Notch\n使用後は /forge で進捗確認が可能になります。解除: /unlink", inline=False)
        embed.add_field(name="/unlink", value="登録済みの紐づけを解除します。例: /unlink", inline=False)
        embed.add_field(name="/list", value="自分の登録情報を表示します。管理者は全登録一覧を見ることができます。", inline=False)
        embed.add_field(name="/mayor", value="現在のSkyBlock市長とバフ情報を表示します。", inline=False)
        embed.add_field(name="/forge", value="あなたのForge進捗を確認し、完了時に通知を予約します。使用例: /forge", inline=False)
        embed.add_field(name="管理者向けコマンド", value="/admin_list, /admin_remove <discord_id>（ADMIN_IDSで指定されたユーザのみ使用可）", inline=False)
        embed.add_field(name="使用例 (手順)", value="1) /link でMinecraft名を登録\n2) /forge で進捗を確認。完了予定があれば通知を予約します\n3) 完了後はDiscordで通知が届きます", inline=False)
        embed.set_footer(text="質問があれば管理者に問い合わせてください")

        await interaction.followup.send(embed=embed, ephemeral=True)

    except Exception as e:
        logger.exception("ヘルプコマンド実行中にエラーが発生しました: %s", interaction.user.id if interaction.user else None)
        await interaction.followup.send("[エラー] ヘルプの表示中にエラーが発生しました。", ephemeral=True)


@bot.tree.command(
    name="unlink",
    description="登録したMinecraftアカウントの紐づけを解除します"
)
async def unlink(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    if not bot.storage:
        await interaction.followup.send("[エラー] データストレージが初期化されていません。管理者にお問い合わせください。", ephemeral=True)
        return
    try:
        existed = await bot.storage.get_uuid(interaction.user.id)
        if not existed:
            await interaction.followup.send("[情報] 登録が見つかりませんでした。", ephemeral=True)
            return

        removed = await bot.storage.unlink_user(interaction.user.id)
        if removed:
            # ログ記録
            try:
                await bot.storage.log_action(interaction.user.id, 'unlink', target_discord_id=interaction.user.id, details=existed)
            except Exception:
                logger.exception("紐づけ解除のログ書き込みに失敗しました: %s", interaction.user.id)

            await interaction.followup.send(f"[完了] 登録 ({existed}) を解除しました。", ephemeral=True)
        else:
            await interaction.followup.send("[エラー] 解除に失敗しました。管理者にお問い合わせください。", ephemeral=True)

    except Exception:
        logger.exception("紐づけ解除エラー: ユーザ %s", interaction.user.id)
        await interaction.followup.send("[エラー] 解除処理中にエラーが発生しました。", ephemeral=True)


@bot.tree.command(
    name="list",
    description="自分の紐づけを表示します。管理権限があれば全登録一覧を表示します。"
)
async def list_command(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    if not bot.storage:
        await interaction.followup.send("[エラー] データストレージが初期化されていません。管理者にお問い合わせください。", ephemeral=True)
        return
    rem = await bot.check_and_update_cooldown(interaction.user.id, 'list')
    if rem > 0:
        await interaction.followup.send(f"コマンドはクールダウン中です。あと {rem} 秒お待ちください。", ephemeral=True)
        return
    try:
        # 管理者は全登録一覧を取得できる（ADMIN_IDS または manage_guild 権限）
        is_admin = (interaction.user.id in getattr(bot, 'admin_ids', set())) or (interaction.guild and getattr(interaction.user, 'guild_permissions', None) and interaction.user.guild_permissions.manage_guild)
        if is_admin:
            rows = await bot.storage.list_all_links(limit=25)
            if not rows:
                await interaction.followup.send("[情報] 登録はありません。", ephemeral=True)
                return

            lines = [f"<@{r[0]}> → {r[1]}" for r in rows]
            text = "\n".join(lines)
            await interaction.followup.send(f"登録一覧（最大25件表示）:\n{text}", ephemeral=True)
            return

        # 一般ユーザーは自分の登録を表示
        uuid = await bot.storage.get_uuid(interaction.user.id)
        if not uuid:
            await interaction.followup.send("[情報] あなたの登録は見つかりませんでした。", ephemeral=True)
        else:
            await interaction.followup.send(f"あなたの登録: {uuid}", ephemeral=True)

    except Exception as e:
        logger.exception("一覧取得コマンドでエラーが発生しました: %s", interaction.user.id if interaction.user else None)
        await interaction.followup.send("[エラー] 一覧取得中にエラーが発生しました。", ephemeral=True)


@bot.tree.command(
    name="admin_list",
    description="管理者: 全登録一覧を表示します (ADMIN_IDSに指定されたユーザのみ)"
)
async def admin_list(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    if not bot.storage:
        await interaction.followup.send("[エラー] データストレージが初期化されていません。管理者にお問い合わせください。", ephemeral=True)
        return
    try:
        rem = await bot.check_and_update_cooldown(interaction.user.id, 'admin_list')
        if rem > 0:
            await interaction.followup.send(f"コマンドはクールダウン中です。あと {rem} 秒お待ちください。", ephemeral=True)
            return
        if interaction.user.id not in getattr(bot, 'admin_ids', set()):
            await interaction.followup.send("[権限エラー] このコマンドは管理者のみ使用できます。", ephemeral=True)
            return

        rows = await bot.storage.list_all_links(limit=500)
        if not rows:
            await interaction.followup.send("[情報] 登録はありません。", ephemeral=True)
            return

        lines = [f"{r[0]} -> {r[1]}" for r in rows]
        text = "\n".join(lines)
        # 管理一覧取得ログ
        try:
            await bot.storage.log_action(interaction.user.id, 'admin_list')
        except Exception:
            logger.exception("admin_list のログ記録に失敗しました: %s", interaction.user.id)

        # 大きすぎるメッセージはファイルで送信
        if len(text) > 1900:
            fp = io.BytesIO(text.encode('utf-8'))
            fp.seek(0)
            await interaction.followup.send("出力が大きいためファイルで送信します。", file=discord.File(fp, filename="admin_list.txt"), ephemeral=True)
        else:
            await interaction.followup.send(f"全登録一覧:\n{text}", ephemeral=True)

    except Exception:
        logger.exception("admin_list コマンド実行中にエラーが発生しました: %s", interaction.user.id)
        await interaction.followup.send("[エラー] 管理一覧の取得中にエラーが発生しました。", ephemeral=True)


@bot.tree.command(
    name="admin_remove",
    description="管理者: 指定したDiscordユーザIDの登録を削除します (ADMIN_IDSに指定されたユーザのみ)"
)
@app_commands.describe(discord_id="削除するDiscordユーザのID（数字）")
async def admin_remove(interaction: discord.Interaction, discord_id: int):
    await interaction.response.defer(ephemeral=True)
    if not bot.storage:
        await interaction.followup.send("[エラー] データストレージが初期化されていません。管理者にお問い合わせください。", ephemeral=True)
        return
    try:
        if interaction.user.id not in getattr(bot, 'admin_ids', set()):
            await interaction.followup.send("[権限エラー] このコマンドは管理者のみ使用できます。", ephemeral=True)
            return
        existed = await bot.storage.get_uuid(discord_id)
        if not existed:
            await interaction.followup.send("[情報] 指定ユーザの登録は見つかりませんでした。", ephemeral=True)
            return

        # 確認フロー: 即時削除ではなく、確認待ちとして保存する
        now = int(time.time())
        bot._pending_admin_removals[interaction.user.id] = {
            'discord_id': discord_id,
            'existed': existed,
            'expires': now + 30,
        }
        await bot.storage.log_action(interaction.user.id, 'admin_remove_requested', target_discord_id=discord_id, details=existed)
        await interaction.followup.send(
            f"削除要求を受け付けました。{discord_id} ({existed}) を削除するには30秒以内に /admin_confirm_remove を実行してください。キャンセルするには /admin_cancel_remove を実行してください。",
            ephemeral=True
        )

    except Exception:
        logger.exception("管理者による削除処理でエラーが発生しました: 実行者=%s 対象=%s", interaction.user.id, discord_id)
        await interaction.followup.send("[エラー] 削除処理中にエラーが発生しました。", ephemeral=True)


@bot.tree.command(
    name="admin_confirm_remove",
    description="管理者: 確認済みの削除要求を実行します"
)
async def admin_confirm_remove(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    if not bot.storage:
        await interaction.followup.send("[エラー] データストレージが初期化されていません。管理者にお問い合わせください。", ephemeral=True)
        return
    try:
        req = bot._pending_admin_removals.get(interaction.user.id)
        if not req or req.get('expires', 0) < int(time.time()):
            bot._pending_admin_removals.pop(interaction.user.id, None)
            await interaction.followup.send("[情報] 確認待ちの削除要求がありません、または期限切れです。", ephemeral=True)
            return

        target = req['discord_id']
        existed = req['existed']
        removed = await bot.storage.unlink_user(target)
        if removed:
            try:
                await bot.storage.log_action(interaction.user.id, 'admin_remove', target_discord_id=target, details=existed)
            except Exception:
                logger.exception("admin_remove のログ記録に失敗しました: 実行者=%s 対象=%s", interaction.user.id, target)

            await interaction.followup.send(f"[完了] {target} の登録 ({existed}) を削除しました。", ephemeral=True)
        else:
            await interaction.followup.send("[エラー] 削除に失敗しました。", ephemeral=True)
        bot._pending_admin_removals.pop(interaction.user.id, None)

    except Exception:
        logger.exception("admin_confirm_remove 実行中にエラーが発生しました: %s", interaction.user.id)
        await interaction.followup.send("[エラー] 確認削除中にエラーが発生しました。", ephemeral=True)


@bot.tree.command(
    name="admin_cancel_remove",
    description="管理者: 保留中の削除要求をキャンセルします"
)
async def admin_cancel_remove(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    if not bot.storage:
        await interaction.followup.send("[エラー] データストレージが初期化されていません。管理者にお問い合わせください。", ephemeral=True)
        return
    try:
        if interaction.user.id in bot._pending_admin_removals:
            bot._pending_admin_removals.pop(interaction.user.id, None)
            await interaction.followup.send("削除要求をキャンセルしました。", ephemeral=True)
        else:
            await interaction.followup.send("キャンセルする削除要求はありません。", ephemeral=True)
    except Exception:
        logger.exception("admin_cancel_remove 実行中にエラーが発生しました: %s", interaction.user.id)
        await interaction.followup.send("[エラー] キャンセル中にエラーが発生しました。", ephemeral=True)


@bot.tree.command(
    name="notifications",
    description="あなたの予約済み通知一覧を表示します。管理者は全件表示できます。"
)
async def notifications(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    if not bot.storage:
        await interaction.followup.send("[エラー] データストレージが初期化されていません。管理者にお問い合わせください。", ephemeral=True)
        return
    try:
        rem = await bot.check_and_update_cooldown(interaction.user.id, 'notifications')
        if rem > 0:
            await interaction.followup.send(f"コマンドはクールダウン中です。あと {rem} 秒お待ちください。", ephemeral=True)
            return

        is_admin = (interaction.user.id in getattr(bot, 'admin_ids', set())) or (interaction.guild and getattr(interaction.user, 'guild_permissions', None) and interaction.user.guild_permissions.manage_guild)
        try:
            rows = await bot.storage.list_pending_notifications()
        except aiosqlite.Error:
            logger.exception("通知一覧の取得に失敗しました (DB エラー)")
            await interaction.followup.send("[エラー] データベースエラーが発生しました。管理者にお問い合わせください。", ephemeral=True)
            return
        if not rows:
            await interaction.followup.send("[情報] 予約中の通知はありません。", ephemeral=True)
            return

        if not is_admin:
            rows = [r for r in rows if int(r['discord_id']) == interaction.user.id]

        if not rows:
            await interaction.followup.send("[情報] あなたの予約中の通知はありません。", ephemeral=True)
            return

        lines = []
        for r in rows:
            ts = int(r['finish_ts'])
            item = r.get('item_id') or 'アイテム'
            lines.append(f"ID={r['id']} ユーザー=<@{r['discord_id']}> アイテム={item} 完了時刻=<t:{ts}:F> チャンネル={r['channel_id']}")

        text = "\n".join(lines)
        await bot.storage.log_action(interaction.user.id, 'notifications_list')
        await interaction.followup.send(f"予約一覧:\n{text}", ephemeral=True)

    except Exception:
        logger.exception("notifications コマンド実行中にエラーが発生しました: %s", interaction.user.id)
        await interaction.followup.send("[エラー] 予約一覧の取得中にエラーが発生しました。", ephemeral=True)


@bot.tree.command(
    name="remove_notification",
    description="予約した通知を削除します（ID指定）。"
)
@app_commands.describe(notif_id="通知ID（/notifications で確認できます）")
async def remove_notification(interaction: discord.Interaction, notif_id: int):
    await interaction.response.defer(ephemeral=True)
    if not bot.storage:
        await interaction.followup.send("[エラー] データストレージが初期化されていません。管理者にお問い合わせください。", ephemeral=True)
        return
    try:
        rem = await bot.check_and_update_cooldown(interaction.user.id, 'remove_notification')
        if rem > 0:
            await interaction.followup.send(f"コマンドはクールダウン中です。あと {rem} 秒お待ちください。", ephemeral=True)
            return

        try:
            rec = await bot.storage.get_notification(notif_id)
        except aiosqlite.Error:
            logger.exception("通知取得に失敗しました (DB エラー): %s", notif_id)
            await interaction.followup.send("[エラー] データベースエラーが発生しました。管理者にお問い合わせください。", ephemeral=True)
            return
        if not rec:
            await interaction.followup.send("[情報] 指定の通知が見つかりませんでした。", ephemeral=True)
            return

        # 所有者または管理者のみ削除可能
        if int(rec['discord_id']) != interaction.user.id and interaction.user.id not in getattr(bot, 'admin_ids', set()):
            await interaction.followup.send("[権限エラー] この通知を削除する権限がありません。", ephemeral=True)
            return

        # 削除前にバックアップして undo 可能にする
        try:
            await bot.storage.remove_notification(notif_id)
            bot._undo_store[interaction.user.id] = {'record': rec, 'expires': int(time.time()) + 30}
            try:
                await bot.storage.log_action(interaction.user.id, 'remove_notification', target_discord_id=rec['discord_id'], details=str(notif_id))
            except Exception:
                logger.exception("remove_notification のログ記録に失敗しました: %s", interaction.user.id)
            await interaction.followup.send(f"[完了] 通知 {notif_id} を削除しました。30秒以内なら /undo_remove で復元できます。", ephemeral=True)
        except aiosqlite.Error:
            logger.exception("通知 %s の削除に失敗しました (DB エラー)", notif_id)
            await interaction.followup.send("[エラー] データベースエラーが発生しました。管理者にお問い合わせください。", ephemeral=True)
        except Exception:
            logger.exception("通知 %s の削除に失敗しました", notif_id)
            await interaction.followup.send("[エラー] 通知の削除に失敗しました。", ephemeral=True)

    except Exception:
        logger.exception("remove_notification 実行中にエラーが発生しました: %s", interaction.user.id)
        await interaction.followup.send("[エラー] 通知削除中にエラーが発生しました。", ephemeral=True)


@bot.tree.command(
    name="undo_remove",
    description="直近に削除した通知を復元します（30秒限定）。"
)
async def undo_remove(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    if not bot.storage:
        await interaction.followup.send("[エラー] データストレージが初期化されていません。管理者にお問い合わせください。", ephemeral=True)
        return
    try:
        rem = await bot.check_and_update_cooldown(interaction.user.id, 'undo_remove')
        if rem > 0:
            await interaction.followup.send(f"コマンドはクールダウン中です。あと {rem} 秒お待ちください。", ephemeral=True)
            return

        entry = bot._undo_store.get(interaction.user.id)
        if not entry or entry.get('expires', 0) < int(time.time()):
            bot._undo_store.pop(interaction.user.id, None)
            await interaction.followup.send("[情報] 復元可能な操作が見つかりませんでした（期限切れか未実行）。", ephemeral=True)
            return

        rec = entry['record']
        try:
            new_id = await bot.storage.add_notification(int(rec['discord_id']), int(rec['channel_id']), rec.get('item_id'), int(rec['finish_ts']))
        except aiosqlite.Error:
            logger.exception("通知の復元に失敗しました (DB エラー)")
            await interaction.followup.send("[エラー] データベースエラーが発生しました。管理者にお問い合わせください。", ephemeral=True)
            return
        bot._schedule_notification_from_record({
            'id': new_id,
            'discord_id': rec['discord_id'],
            'channel_id': rec['channel_id'],
            'item_id': rec.get('item_id'),
            'finish_ts': rec['finish_ts'],
        })
        bot._undo_store.pop(interaction.user.id, None)
        await bot.storage.log_action(interaction.user.id, 'undo_remove', details=str(new_id))
        await interaction.followup.send(f"[完了] 通知を復元しました (ID={new_id})。", ephemeral=True)

    except Exception:
        logger.exception("undo_remove 実行中にエラーが発生しました: %s", interaction.user.id)
        await interaction.followup.send("[エラー] 復元中にエラーが発生しました。", ephemeral=True)

@bot.tree.command(
    name="forge",
    description="現在のForge進捗を確認し、完了時に通知を予約します"
)
async def forge(interaction: discord.Interaction):
    # 初期化ガード
    if not bot.storage:
        await interaction.response.send_message("[エラー] データストレージが初期化されていません。管理者にお問い合わせください。", ephemeral=True)
        return
    if not bot.session:
        await interaction.response.send_message("[エラー] HTTP セッションが初期化されていません。", ephemeral=True)
        return

    uuid = await bot.storage.get_uuid(interaction.user.id)
    if not uuid:
        await interaction.response.send_message("[エラー] 最初に /link コマンドでアカウントを登録してください。", ephemeral=True)
        return

    await interaction.response.defer()
    rem = await bot.check_and_update_cooldown(interaction.user.id, 'forge')
    if rem > 0:
        await interaction.followup.send(f"コマンドはクールダウン中です。あと {rem} 秒お待ちください。", ephemeral=True)
        return

    try:
        try:
            profile_data = await bot.api_client.fetch_player_profiles(uuid)
        except aiohttp.ClientError:
            await interaction.followup.send("[エラー] Hypixel API への接続に失敗しました。")
            logger.exception("Hypixel API への接続エラー (forge): %s", interaction.user.id)
            return
        except asyncio.TimeoutError:
            await interaction.followup.send("[エラー] Hypixel API への接続がタイムアウトしました。")
            logger.exception("Hypixel API タイムアウト (forge): %s", interaction.user.id)
            return

        profiles = profile_data.get("profiles") if profile_data else []
        if not profiles:
            await interaction.followup.send("[エラー] プロフィール情報が見つかりません。")
            return

        active_profile = next((p for p in profiles if p.get("selected")), None)
        if not active_profile:
            await interaction.followup.send("[エラー] 有効なプロフィールが見つかりません。")
            return

        members = active_profile.get("members", {})
        member_data = members.get(uuid)
        if not member_data:
            await interaction.followup.send("[エラー] プレイヤーデータが見つかりません。")
            return

        # Forgeのスロット1を代表して確認するロジック
        forge_processes = member_data.get("forge", {}).get("forge_processes", {}).get("forge_1")

        if not forge_processes:
            await interaction.followup.send("[情報] 現在Forgeのスロット1で進行中のアイテムはありません。")
            return

        item_id = forge_processes.get("item_id")
        finish_time_ms = forge_processes.get("finish_time")
        if not finish_time_ms:
            await interaction.followup.send("[エラー] 完了時間が不明です。")
            return

        now_ms = int(time.time() * 1000)
        remaining_sec = (finish_time_ms - now_ms) / 1000

        if remaining_sec <= 0:
            await interaction.followup.send(f"[完了] {item_id} はすでに完成しています。")
            return

        finish_ts = int(finish_time_ms / 1000)
        await interaction.followup.send(
            f"[タイマー] {item_id} の完成を検知しました。完了予定時刻: <t:{finish_ts}:F> (完了時に通知します)"
        )

        # 永続化してスケジュール
        channel_id = interaction.channel_id or (interaction.channel.id if interaction.channel else None)
        if channel_id is None:
            await interaction.followup.send("[エラー] 通知先のチャンネルが特定できません。", ephemeral=True)
            return

        try:
            notif_id = await bot.storage.add_notification(interaction.user.id, channel_id, item_id, finish_ts)
            # スケジュール
            bot._schedule_notification_from_record({
                'id': notif_id,
                'discord_id': interaction.user.id,
                'channel_id': channel_id,
                'item_id': item_id,
                'finish_ts': finish_ts,
            })
        except aiosqlite.Error:
            logger.exception("ユーザ %s の通知スケジュール作成に失敗しました (DB エラー)", interaction.user.id)
            await interaction.followup.send("[エラー] 通知のスケジュールに失敗しました。", ephemeral=True)
        except Exception:
            logger.exception("ユーザ %s の通知スケジュール作成に失敗しました", interaction.user.id)
            await interaction.followup.send("[エラー] 通知のスケジュールに失敗しました。", ephemeral=True)

    except Exception as e:
        logger.exception("Forge コマンド実行中にエラーが発生しました: %s", interaction.user.id if interaction.user else None)
        await interaction.followup.send("[エラー] Forge情報の解析中にエラーが発生しました。")

# ------------- ユーティリティ & ステータスコマンド -------------
def format_duration(seconds: int) -> str:
    """秒数を日本語の時間表記に変換します（例: 1時間2分3秒）。"""
    try:
        seconds = int(seconds)
    except Exception:
        return "0秒"
    parts: List[str] = []
    hours, rem = divmod(seconds, 3600)
    minutes, secs = divmod(rem, 60)
    if hours:
        parts.append(f"{hours}時間")
    if minutes:
        parts.append(f"{minutes}分")
    parts.append(f"{secs}秒")
    return "".join(parts)


async def _health_check_loop(bot: ForgeManagerBot, interval: int = 600):
    """軽量な定期ヘルスチェック。API呼び出しを試みてログに残すだけです。"""
    while True:
        try:
            if bot.api_client and bot.session:
                # 軽い GET を実行して応答を確認
                await bot.api_client.fetch_skyblock_election()
                logger.debug("ヘルスチェック: Hypixel API 応答正常")
            else:
                logger.debug("ヘルスチェック: セッション未初期化")
        except Exception:
            logger.exception("ヘルスチェックでエラーが発生しました")
        try:
            await asyncio.sleep(interval)
        except asyncio.CancelledError:
            logger.info("ヘルスチェックを停止します")
            break


@bot.tree.command(
    name="status",
    description="Botの簡易ステータスを表示します"
)
async def status(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    # 起動時刻を保持（初回呼び出し時に設定）
    if not hasattr(bot, "_start_ts"):
        bot._start_ts = time.time()
    uptime = int(time.time() - bot._start_ts)
    pending = 0
    try:
        if bot.storage:
            rows = await bot.storage.list_pending_notifications()
            pending = len(rows)
    except Exception:
        logger.exception("ステータス取得時に通知一覧の取得でエラー")
    scheduled = len(getattr(bot, "_scheduled_tasks", {}))
    # ヘルスチェックタスクを遅延起動しておく
    if not getattr(bot, "_health_task", None):
        try:
            bot._health_task = asyncio.create_task(_health_check_loop(bot, interval=900))
        except Exception:
            logger.exception("ヘルスチェックタスクの起動に失敗しました")
    await interaction.followup.send(f"稼働時間: {format_duration(uptime)} 予約通知: {pending} 件 スケジュール済みタスク: {scheduled}", ephemeral=True)


if __name__ == "__main__":
    # 環境変数の必須チェック
    token = os.getenv('DISCORD_TOKEN')
    if not token:
        logger.error('DISCORD_TOKEN が設定されていません。終了します。')
        raise SystemExit(1)

    if not os.getenv('HYPIXEL_API_KEY'):
        logger.warning('HYPIXEL_API_KEY が設定されていません。Hypixel API への呼び出しが失敗する可能性があります。')

    bot.run(token)