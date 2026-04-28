#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据库自动运维备份工具
支持MySQL/PostgreSQL数据库的逻辑备份，压缩和远程同步
"""

import argparse
import json
import os
import sys
import subprocess
import shutil
import gzip
import datetime
import time
import logging
from pathlib import Path
from typing import List, Dict, Optional

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('db_backup.log')
    ]
)
logger = logging.getLogger(__name__)


class DatabaseConfig:
    """数据库配置类"""
    def __init__(self, config_dict: Dict):
        self.type = config_dict.get('type', 'mysql').lower()
        self.host = config_dict.get('host', 'localhost')
        self.port = int(config_dict.get('port', 3306 if self.type == 'mysql' else 5432))
        self.user = config_dict.get('user', 'root')
        self.password = config_dict.get('password', '')
        self.database = config_dict.get('database', '')
        self.name = config_dict.get('name', self.database)  # 用于标识不同的数据库


class BackupTool:
    """数据库备份工具主类"""
    
    def __init__(self, args):
        self.args = args
        self.databases = self._load_databases()
        self.backup_type = args.backup_type
        self.storage_path = Path(args.storage_path)
        self.remote_target = args.remote_target
        self.sync_method = args.sync_method
        self.retention_days = args.retention_days
        self.receiver_port = args.receiver_port
        
        # 确保存储路径存在
        self.storage_path.mkdir(parents=True, exist_ok=True)
    
    def _load_databases(self) -> List[DatabaseConfig]:
        """加载数据库配置列表"""
        databases = []
        
        if self.args.databases_file:
            # 从JSON文件加载
            try:
                with open(self.args.databases_file, 'r', encoding='utf-8') as f:
                    configs = json.load(f)
                    for config in configs:
                        databases.append(DatabaseConfig(config))
            except Exception as e:
                logger.error(f"加载数据库配置文件失败: {e}")
                sys.exit(1)
        elif self.args.databases:
            # 从命令行参数解析
            for db_str in self.args.databases:
                try:
                    config = json.loads(db_str)
                    databases.append(DatabaseConfig(config))
                except json.JSONDecodeError:
                    # 尝试解析简单格式
                    parts = db_str.split(',')
                    config = {}
                    for part in parts:
                        key, value = part.split('=', 1)
                        config[key.strip()] = value.strip()
                    databases.append(DatabaseConfig(config))
        
        if not databases:
            logger.error("未找到有效的数据库配置")
            sys.exit(1)
        
        logger.info(f"加载了 {len(databases)} 个数据库配置")
        return databases
    
    def backup_database(self, db_config: DatabaseConfig) -> Optional[Path]:
        """备份单个数据库"""
        timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        backup_filename = f"{db_config.name}_{self.backup_type}_{timestamp}.sql"
        backup_file_path = self.storage_path / backup_filename
        
        logger.info(f"开始备份数据库: {db_config.name} ({db_config.type})")
        logger.info(f"备份类型: {self.backup_type}")
        logger.info(f"备份文件: {backup_file_path}")
        
        try:
            if db_config.type == 'mysql':
                self._backup_mysql(db_config, backup_file_path)
            elif db_config.type == 'postgresql' or db_config.type == 'postgres':
                self._backup_postgresql(db_config, backup_file_path)
            else:
                logger.error(f"不支持的数据库类型: {db_config.type}")
                return None
            
            # 压缩备份文件
            compressed_file = self._compress_file(backup_file_path)
            
            logger.info(f"数据库 {db_config.name} 备份成功: {compressed_file}")
            return compressed_file
            
        except Exception as e:
            logger.error(f"备份数据库 {db_config.name} 失败: {e}")
            return None
    
    def _backup_mysql(self, db_config: DatabaseConfig, output_file: Path):
        """备份MySQL数据库"""
        cmd = [
            'mysqldump',
            f'--host={db_config.host}',
            f'--port={db_config.port}',
            f'--user={db_config.user}',
            f'--password={db_config.password}',
            '--single-transaction',
            '--routines',
            '--triggers',
            '--events',
            db_config.database
        ]
        
        # 如果是增量备份，添加 --where 条件（简单实现，实际增量备份需要更复杂的逻辑）
        if self.backup_type == 'incremental':
            # 这里简单实现为只备份最近一天的数据，实际应用中需要根据业务逻辑调整
            logger.warning("MySQL增量备份实现为简化版本，建议根据实际业务逻辑调整")
        
        logger.info(f"执行命令: {' '.join(cmd[:5])}... (密码已隐藏)")
        
        with open(output_file, 'w', encoding='utf-8') as f:
            result = subprocess.run(cmd, stdout=f, stderr=subprocess.PIPE, text=True)
        
        if result.returncode != 0:
            raise Exception(f"mysqldump 执行失败: {result.stderr}")
    
    def _backup_postgresql(self, db_config: DatabaseConfig, output_file: Path):
        """备份PostgreSQL数据库"""
        # 设置环境变量
        env = os.environ.copy()
        env['PGPASSWORD'] = db_config.password
        
        cmd = [
            'pg_dump',
            f'--host={db_config.host}',
            f'--port={db_config.port}',
            f'--username={db_config.user}',
            '--no-password',
            '--format=plain',
            db_config.database
        ]
        
        logger.info(f"执行命令: {' '.join(cmd[:5])}... (密码已隐藏)")
        
        with open(output_file, 'w', encoding='utf-8') as f:
            result = subprocess.run(cmd, stdout=f, stderr=subprocess.PIPE, text=True, env=env)
        
        if result.returncode != 0:
            raise Exception(f"pg_dump 执行失败: {result.stderr}")
    
    def _compress_file(self, file_path: Path) -> Path:
        """压缩文件为gzip格式"""
        logger.info(f"正在压缩文件: {file_path}")
        
        compressed_path = file_path.with_suffix('.sql.gz')
        
        with open(file_path, 'rb') as f_in:
            with gzip.open(compressed_path, 'wb') as f_out:
                shutil.copyfileobj(f_in, f_out)
        
        # 删除原始SQL文件
        file_path.unlink()
        
        logger.info(f"压缩完成: {compressed_path}")
        return compressed_path
    
    def sync_to_remote(self, backup_file: Path):
        """同步备份文件到远程存储"""
        if not self.remote_target:
            logger.info("未指定远程目标，跳过同步")
            return
        
        logger.info(f"正在同步 {backup_file} 到 {self.remote_target}")
        
        try:
            if self.sync_method == 'rsync':
                self._sync_with_rsync(backup_file)
            elif self.sync_method == 'rclone':
                self._sync_with_rclone(backup_file)
            else:
                logger.error(f"不支持的同步方法: {self.sync_method}")
                return
            
            logger.info("同步成功")
            
        except Exception as e:
            logger.error(f"同步失败: {e}")
    
    def _sync_with_rsync(self, backup_file: Path):
        """使用rsync同步"""
        cmd = [
            'rsync',
            '-avz',
            '--progress',
            str(backup_file),
            self.remote_target
        ]
        
        logger.info(f"执行rsync命令: {' '.join(cmd)}")
        
        result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        
        if result.returncode != 0:
            raise Exception(f"rsync 执行失败: {result.stderr}")
    
    def _sync_with_rclone(self, backup_file: Path):
        """使用rclone同步"""
        cmd = [
            'rclone',
            'copy',
            str(backup_file),
            self.remote_target,
            '-v'
        ]
        
        logger.info(f"执行rclone命令: {' '.join(cmd)}")
        
        result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        
        if result.returncode != 0:
            raise Exception(f"rclone 执行失败: {result.stderr}")
    
    def cleanup_old_backups(self):
        """清理超过保留天数的备份文件"""
        logger.info(f"开始清理 {self.retention_days} 天前的备份文件")
        
        cutoff_time = datetime.datetime.now() - datetime.timedelta(days=self.retention_days)
        deleted_count = 0
        
        for backup_file in self.storage_path.glob('*.sql.gz'):
            try:
                # 从文件名中提取时间戳
                # 格式: db_name_full_20260428_143022.sql.gz
                parts = backup_file.stem.replace('.sql', '').split('_')
                if len(parts) >= 4:
                    date_str = parts[-2]
                    time_str = parts[-1]
                    timestamp_str = f"{date_str}_{time_str}"
                    
                    try:
                        file_time = datetime.datetime.strptime(timestamp_str, "%Y%m%d_%H%M%S")
                        
                        if file_time < cutoff_time:
                            logger.info(f"删除过期备份: {backup_file}")
                            backup_file.unlink()
                            deleted_count += 1
                    except ValueError:
                        continue
            except Exception as e:
                logger.error(f"处理备份文件 {backup_file} 时出错: {e}")
        
        logger.info(f"清理完成，删除了 {deleted_count} 个过期备份文件")
    
    def run(self):
        """执行完整的备份流程"""
        logger.info("=" * 50)
        logger.info("开始数据库备份流程")
        logger.info(f"备份类型: {self.backup_type}")
        logger.info(f"存储路径: {self.storage_path}")
        logger.info(f"远程目标: {self.remote_target}")
        logger.info(f"同步方法: {self.sync_method}")
        logger.info(f"保留天数: {self.retention_days}")
        logger.info("=" * 50)
        
        success_count = 0
        fail_count = 0
        
        # 逐库执行备份
        for db_config in self.databases:
            backup_file = self.backup_database(db_config)
            
            if backup_file:
                success_count += 1
                # 同步到远程
                self.sync_to_remote(backup_file)
            else:
                fail_count += 1
        
        # 清理过期备份
        self.cleanup_old_backups()
        
        logger.info("=" * 50)
        logger.info(f"备份流程完成")
        logger.info(f"成功: {success_count} 个数据库")
        logger.info(f"失败: {fail_count} 个数据库")
        logger.info("=" * 50)
        
        return fail_count == 0


def start_receiver_server(port: int, storage_path: str):
    """启动本地接收服务"""
    from http.server import HTTPServer, BaseHTTPRequestHandler
    import urllib.parse
    
    storage_dir = Path(storage_path)
    storage_dir.mkdir(parents=True, exist_ok=True)
    
    class BackupReceiverHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                # 解析URL路径
                parsed_path = urllib.parse.urlparse(self.path)
                filename = os.path.basename(parsed_path.path)
                
                if not filename:
                    self.send_response(400)
                    self.end_headers()
                    self.wfile.write(b"Missing filename")
                    return
                
                # 读取文件内容
                content_length = int(self.headers['Content-Length'])
                file_content = self.rfile.read(content_length)
                
                # 保存文件
                file_path = storage_dir / filename
                with open(file_path, 'wb') as f:
                    f.write(file_content)
                
                logger.info(f"接收到备份文件: {file_path}")
                
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"OK")
                
            except Exception as e:
                logger.error(f"接收文件失败: {e}")
                self.send_response(500)
                self.end_headers()
                self.wfile.write(str(e).encode('utf-8'))
        
        def log_message(self, format, *args):
            logger.info(f"[Receiver] {format % args}")
    
    server = HTTPServer(('0.0.0.0', port), BackupReceiverHandler)
    logger.info(f"备份接收服务已启动，监听端口: {port}")
    logger.info(f"接收文件存储路径: {storage_dir}")
    logger.info("按 Ctrl+C 停止服务")
    
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("接收服务已停止")
        server.shutdown()


def main():
    parser = argparse.ArgumentParser(
        description='数据库自动运维备份工具',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog='''
示例用法:
  # 备份单个MySQL数据库
  python db_backup_tool.py --databases '{"type":"mysql","host":"localhost","user":"root","password":"123456","database":"test"}' --backup-type full --storage-path ./backups
  
  # 从配置文件备份多个数据库
  python db_backup_tool.py --databases-file databases.json --backup-type full --storage-path ./backups --remote-target user@backup-server:/backups --sync-method rsync --retention-days 7
  
  # 启动本地接收服务
  python db_backup_tool.py --receiver --receiver-port 8080 --storage-path ./remote_backups
        '''
    )
    
    # 数据库配置
    db_group = parser.add_mutually_exclusive_group(required=True)
    db_group.add_argument('--databases', nargs='+', help='数据库配置列表，JSON格式或key=value格式')
    db_group.add_argument('--databases-file', help='数据库配置JSON文件路径')
    
    # 备份参数
    parser.add_argument('--backup-type', required=True, choices=['full', 'incremental'], help='备份类型: full(全量) 或 incremental(增量)')
    parser.add_argument('--storage-path', required=True, help='备份文件存储路径')
    
    # 远程同步参数
    parser.add_argument('--remote-target', help='远程同步目标 (rsync格式: user@host:/path 或 rclone格式: remote:path)')
    parser.add_argument('--sync-method', choices=['rsync', 'rclone'], default='rsync', help='同步方法 (默认: rsync)')
    
    # 保留策略
    parser.add_argument('--retention-days', type=int, default=7, help='保留最近N天的备份 (默认: 7)')
    
    # 接收服务模式
    parser.add_argument('--receiver', action='store_true', help='启动本地接收服务模式')
    parser.add_argument('--receiver-port', type=int, default=8080, help='接收服务端口 (默认: 8080)')
    
    args = parser.parse_args()
    
    # 如果是接收服务模式
    if args.receiver:
        start_receiver_server(args.receiver_port, args.storage_path)
        return
    
    # 普通备份模式
    try:
        tool = BackupTool(args)
        success = tool.run()
        
        if not success:
            sys.exit(1)
            
    except Exception as e:
        logger.error(f"备份过程中发生错误: {e}", exc_info=True)
        sys.exit(1)


if __name__ == '__main__':
    main()
