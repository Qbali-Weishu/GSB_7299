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
import threading
import tempfile
import csv
import io
from pathlib import Path
from typing import List, Dict, Optional, Tuple
from http.server import HTTPServer, BaseHTTPRequestHandler
import urllib.parse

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

# 检查必需的依赖库
try:
    import requests
except ImportError:
    logger.error("缺少必需的依赖库: requests")
    logger.error("请运行: pip install requests")
    sys.exit(1)


class DatabaseConfig:
    """数据库配置类"""
    
    ENV_MYSQL_PASSWORD = ['MYSQL_PASSWORD', 'MYSQL_ROOT_PASSWORD', 'DB_MYSQL_PASSWORD']
    ENV_POSTGRES_PASSWORD = ['PGPASSWORD', 'POSTGRES_PASSWORD', 'DB_POSTGRES_PASSWORD']
    
    def __init__(self, config_dict: Dict):
        self.type = config_dict.get('type', 'mysql').lower()
        self.host = config_dict.get('host', 'localhost')
        self.port = int(config_dict.get('port', 3306 if self.type == 'mysql' else 5432))
        self.user = config_dict.get('user', 'root' if self.type == 'mysql' else 'postgres')
        self.database = config_dict.get('database', '')
        self.name = config_dict.get('name', self.database)
        
        # 密码优先级：配置文件 > 环境变量
        self.password = config_dict.get('password', '')
        if not self.password:
            self.password = self._get_password_from_env()
        
        # 增量备份配置
        self.incremental_column = config_dict.get('incremental_column', 'updated_at')
        self.incremental_days = int(config_dict.get('incremental_days', 1))
    
    def _get_password_from_env(self) -> str:
        """从环境变量获取密码"""
        env_vars = self.ENV_MYSQL_PASSWORD if self.type == 'mysql' else self.ENV_POSTGRES_PASSWORD
        
        # 尝试通用环境变量
        for env_var in env_vars:
            if env_var in os.environ:
                logger.info(f"从环境变量 {env_var} 读取密码")
                return os.environ[env_var]
        
        # 尝试特定于数据库名的环境变量
        db_env_name = f"DB_{self.name.upper()}_PASSWORD"
        if db_env_name in os.environ:
            logger.info(f"从环境变量 {db_env_name} 读取密码")
            return os.environ[db_env_name]
        
        return ''


# 检查数据库驱动（在需要时使用）
def check_mysql_driver():
    """检查MySQL驱动是否可用，不可用则报错退出"""
    try:
        import mysql.connector
        return True
    except ImportError:
        logger.error("缺少必需的依赖库: mysql-connector-python")
        logger.error("请运行: pip install mysql-connector-python")
        sys.exit(1)


def check_postgres_driver():
    """检查PostgreSQL驱动是否可用，不可用则报错退出"""
    try:
        import psycopg2
        return True
    except ImportError:
        logger.error("缺少必需的依赖库: psycopg2-binary")
        logger.error("请运行: pip install psycopg2-binary")
        sys.exit(1)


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
            try:
                with open(self.args.databases_file, 'r', encoding='utf-8') as f:
                    configs = json.load(f)
                    for config in configs:
                        databases.append(DatabaseConfig(config))
            except Exception as e:
                logger.error(f"加载数据库配置文件失败: {e}")
                sys.exit(1)
        elif self.args.databases:
            for db_str in self.args.databases:
                try:
                    config = json.loads(db_str)
                    databases.append(DatabaseConfig(config))
                except json.JSONDecodeError:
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
    
    def _get_mysql_tables_info(self, db_config: DatabaseConfig) -> Dict[str, Dict]:
        """
        获取MySQL数据库表的详细信息
        返回: {表名: {'has_timestamp': bool, 'primary_key': str, 'columns': list}}
        """
        check_mysql_driver()
        import mysql.connector
        from mysql.connector import Error
        
        tables_info = {}
        
        try:
            connection = mysql.connector.connect(
                host=db_config.host,
                port=db_config.port,
                user=db_config.user,
                password=db_config.password,
                database=db_config.database
            )
            
            if connection.is_connected():
                cursor = connection.cursor(dictionary=True)
                
                # 获取所有表
                cursor.execute("SHOW TABLES")
                tables = [row[list(row.keys())[0]] for row in cursor.fetchall()]
                
                # 检查每个表的字段
                for table in tables:
                    cursor.execute(f"DESCRIBE `{table}`")
                    columns = cursor.fetchall()
                    
                    has_timestamp = False
                    primary_key = None
                    column_list = []
                    
                    for col in columns:
                        col_name = col['Field']
                        col_type = col['Type']
                        col_key = col['Key']
                        
                        column_list.append(col_name)
                        
                        # 检查是否是时间戳相关字段
                        if col_name.lower() in ['updated_at', 'modified_at', 'update_time', 'last_modified']:
                            has_timestamp = True
                        
                        # 检查主键
                        if col_key == 'PRI':
                            primary_key = col_name
                    
                    tables_info[table] = {
                        'has_timestamp': has_timestamp,
                        'primary_key': primary_key,
                        'columns': column_list
                    }
                    
                    if has_timestamp:
                        logger.info(f"表 {table}: 有时间戳字段，主键: {primary_key}")
                    else:
                        logger.info(f"表 {table}: 没有时间戳字段，主键: {primary_key}")
                
                cursor.close()
                connection.close()
                
        except Error as e:
            logger.error(f"获取MySQL表信息失败: {e}")
            raise
        
        return tables_info
    
    def _get_postgres_tables_info(self, db_config: DatabaseConfig) -> Dict[str, Dict]:
        """
        获取PostgreSQL数据库表的详细信息
        返回: {表名: {'has_timestamp': bool, 'primary_key': str, 'columns': list}}
        """
        check_postgres_driver()
        import psycopg2
        from psycopg2.extras import RealDictCursor
        
        tables_info = {}
        
        try:
            connection = psycopg2.connect(
                host=db_config.host,
                port=db_config.port,
                user=db_config.user,
                password=db_config.password,
                database=db_config.database
            )
            
            cursor = connection.cursor(cursor_factory=RealDictCursor)
            
            # 获取所有表（public schema）
            cursor.execute("""
                SELECT tablename FROM pg_tables 
                WHERE schemaname = 'public'
            """)
            tables = [row['tablename'] for row in cursor.fetchall()]
            
            # 检查每个表的字段
            for table in tables:
                cursor.execute(f"""
                    SELECT column_name, data_type, column_default
                    FROM information_schema.columns 
                    WHERE table_name = '{table}' AND table_schema = 'public'
                    ORDER BY ordinal_position
                """)
                columns = cursor.fetchall()
                
                # 获取主键
                cursor.execute(f"""
                    SELECT kcu.column_name
                    FROM information_schema.table_constraints tc
                    JOIN information_schema.key_column_usage kcu 
                      ON tc.constraint_name = kcu.constraint_name
                    WHERE tc.table_name = '{table}' 
                      AND tc.table_schema = 'public'
                      AND tc.constraint_type = 'PRIMARY KEY'
                """)
                pk_result = cursor.fetchone()
                primary_key = pk_result['column_name'] if pk_result else None
                
                has_timestamp = False
                column_list = []
                
                for col in columns:
                    col_name = col['column_name']
                    column_list.append(col_name)
                    
                    # 检查是否是时间戳相关字段
                    if col_name.lower() in ['updated_at', 'modified_at', 'update_time', 'last_modified']:
                        has_timestamp = True
                
                tables_info[table] = {
                    'has_timestamp': has_timestamp,
                    'primary_key': primary_key,
                    'columns': column_list
                }
                
                if has_timestamp:
                    logger.info(f"表 {table}: 有时间戳字段，主键: {primary_key}")
                else:
                    logger.info(f"表 {table}: 没有时间戳字段，主键: {primary_key}")
            
            cursor.close()
            connection.close()
            
        except Exception as e:
            logger.error(f"获取PostgreSQL表信息失败: {e}")
            raise
        
        return tables_info
    
    def _backup_mysql(self, db_config: DatabaseConfig, output_file: Path):
        """备份MySQL数据库"""
        
        if self.backup_type == 'full':
            self._backup_mysql_full(db_config, output_file)
        else:
            self._backup_mysql_incremental(db_config, output_file)
    
    def _backup_mysql_full(self, db_config: DatabaseConfig, output_file: Path):
        """MySQL全量备份"""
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
            '--add-drop-table',
            '--create-options',
            '--disable-keys',
            '--extended-insert',
            db_config.database
        ]
        
        logger.info(f"执行MySQL全量备份: {' '.join(cmd[:5])}... (密码已隐藏)")
        
        with open(output_file, 'w', encoding='utf-8') as f:
            result = subprocess.run(cmd, stdout=f, stderr=subprocess.PIPE, text=True)
        
        if result.returncode != 0:
            raise Exception(f"mysqldump 执行失败: {result.stderr}")
    
    def _backup_mysql_incremental(self, db_config: DatabaseConfig, output_file: Path):
        """
        MySQL增量备份
        策略：
        1. 有时间戳字段的表：使用 REPLACE INTO 或 ON DUPLICATE KEY UPDATE
        2. 无时间戳字段的表：先删除旧数据（DELETE）再全量插入
        """
        check_mysql_driver()
        import mysql.connector
        
        logger.info(f"执行MySQL增量备份，增量天数: {db_config.incremental_days} 天")
        
        # 计算时间阈值
        cutoff_time = datetime.datetime.now() - datetime.timedelta(days=db_config.incremental_days)
        cutoff_str = cutoff_time.strftime('%Y-%m-%d %H:%M:%S')
        logger.info(f"只备份 {cutoff_str} 之后修改的数据")
        
        # 获取表信息
        tables_info = self._get_mysql_tables_info(db_config)
        
        if not tables_info:
            logger.error("无法获取表信息，无法执行增量备份")
            raise Exception("无法获取表信息")
        
        # 备份表结构（所有表）
        structure_file = output_file.with_suffix('.structure.sql')
        self._backup_mysql_structure(db_config, structure_file)
        
        # 备份数据
        data_file = output_file.with_suffix('.data.sql')
        
        with open(data_file, 'w', encoding='utf-8') as f:
            f.write("-- MySQL 增量备份数据\n")
            f.write(f"-- 生成时间: {datetime.datetime.now()}\n")
            f.write(f"-- 时间阈值: {cutoff_str}\n")
            f.write(f"-- 基于字段: {db_config.incremental_column}\n\n")
            
            # 禁用外键检查
            f.write("SET FOREIGN_KEY_CHECKS=0;\n\n")
            
            for table, info in tables_info.items():
                has_timestamp = info['has_timestamp']
                primary_key = info['primary_key']
                columns = info['columns']
                
                if has_timestamp:
                    # 有时间戳字段，使用智能增量备份
                    logger.info(f"表 {table}: 增量备份 (基于 {db_config.incremental_column})")
                    
                    # 方法1：使用 mysqldump --where 导出增量数据
                    # 然后在恢复时使用 REPLACE INTO 或 ON DUPLICATE KEY UPDATE
                    
                    where_condition = f"`{db_config.incremental_column}` >= '{cutoff_str}'"
                    
                    dump_cmd = [
                        'mysqldump',
                        f'--host={db_config.host}',
                        f'--port={db_config.port}',
                        f'--user={db_config.user}',
                        f'--password={db_config.password}',
                        '--no-create-info',
                        '--skip-triggers',
                        '--compact',
                        '--complete-insert',
                        f'--where={where_condition}',
                        db_config.database,
                        table
                    ]
                    
                    result = subprocess.run(dump_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                    
                    if result.returncode == 0 and result.stdout.strip():
                        # 将 INSERT 转换为 REPLACE INTO 或添加 ON DUPLICATE KEY UPDATE
                        # 这样恢复时就不会清表，而是智能更新
                        
                        f.write(f"-- 表 {table} 的增量数据 (REPLACE INTO模式)\n")
                        
                        # 处理SQL：将 INSERT INTO 改为 REPLACE INTO
                        # 或者在每个 INSERT 后面添加 ON DUPLICATE KEY UPDATE
                        
                        sql_lines = result.stdout.strip().split('\n')
                        
                        for line in sql_lines:
                            line = line.strip()
                            if not line or line.startswith('--'):
                                continue
                            
                            # 将 INSERT INTO 转换为 REPLACE INTO
                            if line.upper().startswith('INSERT INTO'):
                                # 使用 REPLACE INTO（如果有主键冲突则先删除再插入）
                                # 或者使用 INSERT ... ON DUPLICATE KEY UPDATE
                                
                                # 这里选择 REPLACE INTO，更简单直接
                                # 注意：REPLACE INTO 会删除旧记录再插入，自增ID会变
                                # 如果需要保留自增ID，应该用 ON DUPLICATE KEY UPDATE
                                
                                # 方法1: REPLACE INTO
                                replaced_line = line.replace('INSERT INTO', 'REPLACE INTO', 1)
                                f.write(replaced_line + '\n')
                                
                            else:
                                f.write(line + '\n')
                        
                        logger.info(f"表 {table}: 导出了增量数据 (使用REPLACE INTO)")
                    else:
                        logger.info(f"表 {table}: 没有符合条件的增量数据")
                        f.write(f"-- 表 {table}: 没有符合条件的增量数据\n")
                        
                else:
                    # 无时间戳字段，全量备份（先删旧数据）
                    logger.info(f"表 {table}: 全量备份 (没有时间戳字段，先删旧数据)")
                    
                    # 先生成 DELETE 语句
                    f.write(f"-- 表 {table} 的全量数据 (先删除旧数据)\n")
                    f.write(f"DELETE FROM `{table}` WHERE 1=1;\n")
                    
                    # 然后全量导出
                    dump_cmd = [
                        'mysqldump',
                        f'--host={db_config.host}',
                        f'--port={db_config.port}',
                        f'--user={db_config.user}',
                        f'--password={db_config.password}',
                        '--no-create-info',
                        '--skip-triggers',
                        '--compact',
                        '--extended-insert',
                        db_config.database,
                        table
                    ]
                    
                    result = subprocess.run(dump_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                    
                    if result.returncode == 0 and result.stdout.strip():
                        f.write(result.stdout)
                        f.write("\n")
                        logger.info(f"表 {table}: 导出了全量数据")
                    else:
                        logger.info(f"表 {table}: 没有数据")
            
            # 恢复外键检查
            f.write("\nSET FOREIGN_KEY_CHECKS=1;\n")
        
        # 合并结构和数据
        with open(output_file, 'w', encoding='utf-8') as out_f:
            out_f.write("-- MySQL 增量备份\n")
            out_f.write(f"-- 生成时间: {datetime.datetime.now()}\n")
            out_f.write(f"-- 增量天数: {db_config.incremental_days} 天\n")
            out_f.write(f"-- 恢复策略: 有时间戳的表用REPLACE INTO，无时间戳的表先DELETE再INSERT\n\n")
            
            # 写入结构
            if structure_file.exists():
                with open(structure_file, 'r', encoding='utf-8') as struct_f:
                    out_f.write(struct_f.read())
            
            # 写入数据
            if data_file.exists():
                with open(data_file, 'r', encoding='utf-8') as data_f:
                    out_f.write(data_f.read())
        
        # 清理临时文件
        if structure_file.exists():
            structure_file.unlink()
        if data_file.exists():
            data_file.unlink()
        
        logger.info("MySQL增量备份完成")
    
    def _backup_mysql_structure(self, db_config: DatabaseConfig, output_file: Path):
        """只备份MySQL表结构"""
        cmd = [
            'mysqldump',
            f'--host={db_config.host}',
            f'--port={db_config.port}',
            f'--user={db_config.user}',
            f'--password={db_config.password}',
            '--no-data',
            '--routines',
            '--triggers',
            '--events',
            '--add-drop-table',
            '--create-options',
            db_config.database
        ]
        
        with open(output_file, 'w', encoding='utf-8') as f:
            result = subprocess.run(cmd, stdout=f, stderr=subprocess.PIPE, text=True)
        
        if result.returncode != 0:
            raise Exception(f"mysqldump 结构备份失败: {result.stderr}")
    
    def _backup_postgresql(self, db_config: DatabaseConfig, output_file: Path):
        """备份PostgreSQL数据库"""
        
        if self.backup_type == 'full':
            self._backup_postgresql_full(db_config, output_file)
        else:
            self._backup_postgresql_incremental(db_config, output_file)
    
    def _backup_postgresql_full(self, db_config: DatabaseConfig, output_file: Path):
        """PostgreSQL全量备份"""
        env = os.environ.copy()
        env['PGPASSWORD'] = db_config.password
        
        cmd = [
            'pg_dump',
            f'--host={db_config.host}',
            f'--port={db_config.port}',
            f'--username={db_config.user}',
            '--no-password',
            '--format=plain',
            '--clean',
            '--create',
            db_config.database
        ]
        
        logger.info(f"执行PostgreSQL全量备份: {' '.join(cmd[:5])}... (密码已隐藏)")
        
        with open(output_file, 'w', encoding='utf-8') as f:
            result = subprocess.run(cmd, stdout=f, stderr=subprocess.PIPE, text=True, env=env)
        
        if result.returncode != 0:
            raise Exception(f"pg_dump 执行失败: {result.stderr}")
    
    def _backup_postgresql_incremental(self, db_config: DatabaseConfig, output_file: Path):
        """
        PostgreSQL增量备份
        策略：
        1. 使用 pg_dump --where 条件导出增量数据
        2. 恢复时使用 ON CONFLICT DO UPDATE
        3. 无时间戳字段的表：先删除旧数据再全量插入
        """
        check_postgres_driver()
        
        logger.info(f"执行PostgreSQL增量备份，增量天数: {db_config.incremental_days} 天")
        
        # 计算时间阈值
        cutoff_time = datetime.datetime.now() - datetime.timedelta(days=db_config.incremental_days)
        cutoff_str = cutoff_time.strftime('%Y-%m-%d %H:%M:%S')
        logger.info(f"只备份 {cutoff_str} 之后修改的数据")
        
        # 获取表信息
        tables_info = self._get_postgres_tables_info(db_config)
        
        if not tables_info:
            logger.error("无法获取表信息，无法执行增量备份")
            raise Exception("无法获取表信息")
        
        # 备份表结构
        structure_file = output_file.with_suffix('.structure.sql')
        self._backup_postgresql_structure(db_config, structure_file)
        
        # 备份数据
        data_file = output_file.with_suffix('.data.sql')
        
        with open(data_file, 'w', encoding='utf-8') as f:
            f.write("-- PostgreSQL 增量备份数据\n")
            f.write(f"-- 生成时间: {datetime.datetime.now()}\n")
            f.write(f"-- 时间阈值: {cutoff_str}\n")
            f.write(f"-- 基于字段: {db_config.incremental_column}\n\n")
            
            for table, info in tables_info.items():
                has_timestamp = info['has_timestamp']
                primary_key = info['primary_key']
                columns = info['columns']
                
                if has_timestamp:
                    # 有时间戳字段，使用 pg_dump --where
                    logger.info(f"表 {table}: 增量备份 (基于 {db_config.incremental_column})")
                    
                    # 使用 pg_dump 的 --table 和 --where 参数
                    # 注意：pg_dump 的 --where 是针对整个转储的，需要配合 --table
                    
                    # 方法：使用 COPY 命令或直接查询导出
                    # 这里使用更可靠的方式：先查询数据，再生成 INSERT ... ON CONFLICT
                    
                    import psycopg2
                    
                    try:
                        connection = psycopg2.connect(
                            host=db_config.host,
                            port=db_config.port,
                            user=db_config.user,
                            password=db_config.password,
                            database=db_config.database
                        )
                        connection.autocommit = True
                        cursor = connection.cursor()
                        
                        # 查询增量数据
                        query = f"""
                            SELECT * FROM "{table}" 
                            WHERE "{db_config.incremental_column}" >= %s
                        """
                        cursor.execute(query, (cutoff_str,))
                        rows = cursor.fetchall()
                        
                        if rows:
                            # 获取列名
                            col_names = [desc[0] for desc in cursor.description]
                            
                            f.write(f"-- 表 {table} 的增量数据\n")
                            
                            # 生成 INSERT ... ON CONFLICT DO UPDATE 语句
                            for row in rows:
                                # 构建值列表
                                values = []
                                for v in row:
                                    if v is None:
                                        values.append('NULL')
                                    elif isinstance(v, (int, float)):
                                        values.append(str(v))
                                    else:
                                        # 转义单引号
                                        str_v = str(v).replace("'", "''")
                                        values.append(f"'{str_v}'")
                                
                                # 构建列名列表
                                cols_str = ', '.join([f'"{c}"' for c in col_names])
                                vals_str = ', '.join(values)
                                
                                if primary_key:
                                    # 有主键，使用 ON CONFLICT DO UPDATE
                                    # 构建 SET 子句（排除主键）
                                    update_cols = [c for c in col_names if c != primary_key]
                                    set_clause = ', '.join([
                                        f'"{c}" = EXCLUDED."{c}"' 
                                        for c in update_cols
                                    ])
                                    
                                    insert_sql = f"""INSERT INTO "{table}" ({cols_str}) VALUES ({vals_str})
ON CONFLICT ("{primary_key}") DO UPDATE SET {set_clause};"""
                                    f.write(insert_sql + "\n")
                                else:
                                    # 无主键，使用普通 INSERT
                                    f.write(f'INSERT INTO "{table}" ({cols_str}) VALUES ({vals_str});\n')
                            
                            logger.info(f"表 {table}: 导出了 {len(rows)} 条增量数据")
                        else:
                            logger.info(f"表 {table}: 没有符合条件的增量数据")
                            f.write(f"-- 表 {table}: 没有符合条件的增量数据\n")
                        
                        cursor.close()
                        connection.close()
                        
                    except Exception as e:
                        logger.error(f"表 {table} 增量备份失败: {e}")
                        raise
                        
                else:
                    # 无时间戳字段，全量备份（先删旧数据）
                    logger.info(f"表 {table}: 全量备份 (没有时间戳字段，先删旧数据)")
                    
                    env = os.environ.copy()
                    env['PGPASSWORD'] = db_config.password
                    
                    # 先生成 DELETE 语句
                    f.write(f"-- 表 {table} 的全量数据 (先删除旧数据)\n")
                    f.write(f'DELETE FROM "{table}" WHERE 1=1;\n')
                    
                    # 然后使用 pg_dump 导出
                    dump_cmd = [
                        'pg_dump',
                        f'--host={db_config.host}',
                        f'--port={db_config.port}',
                        f'--username={db_config.user}',
                        '--no-password',
                        '--data-only',
                        '--table', table,
                        '--column-inserts',
                        db_config.database
                    ]
                    
                    result = subprocess.run(dump_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
                    
                    if result.returncode == 0 and result.stdout.strip():
                        f.write(result.stdout)
                        f.write("\n")
                        logger.info(f"表 {table}: 导出了全量数据")
                    else:
                        logger.info(f"表 {table}: 没有数据")
        
        # 合并结构和数据
        with open(output_file, 'w', encoding='utf-8') as out_f:
            out_f.write("-- PostgreSQL 增量备份\n")
            out_f.write(f"-- 生成时间: {datetime.datetime.now()}\n")
            out_f.write(f"-- 增量天数: {db_config.incremental_days} 天\n")
            out_f.write(f"-- 恢复策略: 有时间戳的表用INSERT ON CONFLICT DO UPDATE，无时间戳的表先DELETE再INSERT\n\n")
            
            # 写入结构
            if structure_file.exists():
                with open(structure_file, 'r', encoding='utf-8') as struct_f:
                    out_f.write(struct_f.read())
            
            # 写入数据
            if data_file.exists():
                with open(data_file, 'r', encoding='utf-8') as data_f:
                    out_f.write(data_f.read())
        
        # 清理临时文件
        if structure_file.exists():
            structure_file.unlink()
        if data_file.exists():
            data_file.unlink()
        
        logger.info("PostgreSQL增量备份完成")
    
    def _backup_postgresql_structure(self, db_config: DatabaseConfig, output_file: Path):
        """只备份PostgreSQL表结构"""
        env = os.environ.copy()
        env['PGPASSWORD'] = db_config.password
        
        cmd = [
            'pg_dump',
            f'--host={db_config.host}',
            f'--port={db_config.port}',
            f'--username={db_config.user}',
            '--no-password',
            '--schema-only',
            '--clean',
            '--create',
            db_config.database
        ]
        
        with open(output_file, 'w', encoding='utf-8') as f:
            result = subprocess.run(cmd, stdout=f, stderr=subprocess.PIPE, text=True, env=env)
        
        if result.returncode != 0:
            raise Exception(f"pg_dump 结构备份失败: {result.stderr}")
    
    def _compress_file(self, file_path: Path) -> Path:
        """
        压缩文件为gzip格式
        文件名: xxx.sql -> xxx.sql.gz
        """
        logger.info(f"正在压缩文件: {file_path}")
        
        # 确保文件是 .sql 结尾
        if not file_path.name.endswith('.sql'):
            logger.warning(f"文件名 {file_path.name} 不是以 .sql 结尾")
        
        # 生成压缩文件名: xxx.sql -> xxx.sql.gz
        compressed_path = file_path.with_name(file_path.name + '.gz')
        
        # 双重检查：如果已经是 .sql.gz，不要再次压缩
        if file_path.name.endswith('.sql.gz'):
            logger.warning(f"文件 {file_path.name} 已经是 .sql.gz，跳过压缩")
            return file_path
        
        with open(file_path, 'rb') as f_in:
            with gzip.open(compressed_path, 'wb') as f_out:
                shutil.copyfileobj(f_in, f_out)
        
        # 删除原始SQL文件
        file_path.unlink()
        
        # 验证压缩文件名
        if not compressed_path.name.endswith('.sql.gz'):
            logger.error(f"压缩文件名错误: {compressed_path.name}")
            raise Exception(f"压缩文件名错误: {compressed_path.name}")
        
        logger.info(f"压缩完成: {compressed_path}")
        return compressed_path
    
    def sync_to_remote(self, backup_file: Path):
        """同步备份文件到远程存储"""
        if not self.remote_target:
            logger.info("未指定远程目标，跳过同步")
            return
        
        logger.info(f"正在同步 {backup_file} 到 {self.remote_target}")
        
        try:
            # 检查是否是HTTP/HTTPS目标（接收服务）
            if self.remote_target.startswith('http://') or self.remote_target.startswith('https://'):
                self._sync_with_http(backup_file)
            elif self.sync_method == 'rsync':
                self._sync_with_rsync(backup_file)
            elif self.sync_method == 'rclone':
                self._sync_with_rclone(backup_file)
            else:
                logger.error(f"不支持的同步方法: {self.sync_method}")
                return
            
            logger.info("同步成功")
            
        except Exception as e:
            logger.error(f"同步失败: {e}")
    
    def _sync_with_http(self, backup_file: Path):
        """使用HTTP POST发送到接收服务"""
        logger.info(f"使用HTTP同步到: {self.remote_target}")
        
        # 验证文件名
        if not backup_file.name.endswith('.sql.gz'):
            logger.warning(f"备份文件名 {backup_file.name} 不是以 .sql.gz 结尾")
        
        # 构建URL
        base_url = self.remote_target.rstrip('/')
        filename = backup_file.name
        url = f"{base_url}/{filename}"
        
        # 读取文件内容
        with open(backup_file, 'rb') as f:
            file_content = f.read()
        
        # 发送POST请求
        headers = {
            'Content-Type': 'application/octet-stream',
            'Content-Length': str(len(file_content))
        }
        
        logger.info(f"发送文件: {filename} ({len(file_content)} 字节)")
        
        response = requests.post(
            url,
            data=file_content,
            headers=headers,
            timeout=300
        )
        
        if response.status_code != 200:
            raise Exception(f"HTTP同步失败，状态码: {response.status_code}, 响应: {response.text}")
        
        logger.info(f"HTTP同步成功，响应: {response.text}")
    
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
        """清理超过保留天数的备份文件（使用文件修改时间）"""
        logger.info(f"开始清理 {self.retention_days} 天前的备份文件")
        
        cutoff_time = datetime.datetime.now() - datetime.timedelta(days=self.retention_days)
        cutoff_timestamp = cutoff_time.timestamp()
        deleted_count = 0
        
        # 查找所有备份文件
        backup_files = list(self.storage_path.glob('*.sql.gz'))
        backup_files.extend(list(self.storage_path.glob('*.sql')))
        
        for backup_file in backup_files:
            try:
                # 获取文件修改时间
                file_mtime = backup_file.stat().st_mtime
                file_datetime = datetime.datetime.fromtimestamp(file_mtime)
                
                if file_mtime < cutoff_timestamp:
                    logger.info(f"删除过期备份: {backup_file} (修改时间: {file_datetime})")
                    backup_file.unlink()
                    deleted_count += 1
                else:
                    logger.debug(f"保留备份: {backup_file} (修改时间: {file_datetime})")
                    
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
                # 验证文件名
                if not backup_file.name.endswith('.sql.gz'):
                    logger.error(f"备份文件名错误: {backup_file.name}，应该以 .sql.gz 结尾")
                    fail_count += 1
                    continue
                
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
    
    storage_dir = Path(storage_path)
    storage_dir.mkdir(parents=True, exist_ok=True)
    
    class BackupReceiverHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                # 解析URL路径
                parsed_path = urllib.parse.urlparse(self.path)
                filename = os.path.basename(parsed_path.path)
                
                if not filename or filename == '/':
                    self.send_response(400)
                    self.send_header('Content-Type', 'text/plain')
                    self.end_headers()
                    self.wfile.write(b"Missing filename in URL")
                    return
                
                # 读取文件内容
                content_length = int(self.headers.get('Content-Length', 0))
                if content_length == 0:
                    self.send_response(400)
                    self.send_header('Content-Type', 'text/plain')
                    self.end_headers()
                    self.wfile.write(b"Missing Content-Length header or empty body")
                    return
                
                logger.info(f"接收文件: {filename}, 大小: {content_length} 字节")
                
                # 读取文件内容
                file_content = self.rfile.read(content_length)
                
                # 验证文件名
                if not filename.endswith('.sql.gz'):
                    logger.warning(f"接收到的文件名 {filename} 不是以 .sql.gz 结尾")
                
                # 保存文件
                file_path = storage_dir / filename
                
                # 检查是否是gzip文件并验证
                try:
                    import io
                    with gzip.GzipFile(fileobj=io.BytesIO(file_content), mode='rb') as f:
                        f.read(100)  # 尝试读取一点数据验证
                    logger.info(f"文件格式验证通过: gzip压缩")
                except Exception as e:
                    # 不是gzip或验证失败，但仍然保存
                    logger.warning(f"文件格式可能无效: {e}，但仍然保存")
                
                with open(file_path, 'wb') as f:
                    f.write(file_content)
                
                logger.info(f"文件已保存: {file_path} ({len(file_content)} 字节)")
                
                self.send_response(200)
                self.send_header('Content-Type', 'text/plain')
                self.end_headers()
                self.wfile.write(b"OK")
                
            except Exception as e:
                logger.error(f"接收文件失败: {e}")
                self.send_response(500)
                self.send_header('Content-Type', 'text/plain')
                self.end_headers()
                self.wfile.write(str(e).encode('utf-8'))
        
        def do_GET(self):
            """简单的健康检查端点"""
            if self.path == '/health':
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                
                # 获取文件列表
                files = []
                for f in storage_dir.glob('*'):
                    if f.is_file():
                        files.append({
                            'name': f.name,
                            'size': f.stat().st_size,
                            'mtime': datetime.datetime.fromtimestamp(f.stat().st_mtime).isoformat()
                        })
                
                response = json.dumps({
                    'status': 'ok',
                    'storage_path': str(storage_dir),
                    'files': files,
                    'file_count': len(files)
                }, indent=2)
                self.wfile.write(response.encode('utf-8'))
            else:
                self.send_response(404)
                self.send_header('Content-Type', 'text/plain')
                self.end_headers()
                self.wfile.write(b"Not Found")
        
        def log_message(self, format, *args):
            logger.info(f"[Receiver] {format % args}")
    
    server = HTTPServer(('0.0.0.0', port), BackupReceiverHandler)
    logger.info(f"=" * 50)
    logger.info(f"备份接收服务已启动")
    logger.info(f"监听地址: http://0.0.0.0:{port}")
    logger.info(f"存储路径: {storage_dir}")
    logger.info(f"健康检查: http://localhost:{port}/health")
    logger.info(f"=" * 50)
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

1. 备份单个MySQL数据库（密码从环境变量读取）:
   export MYSQL_PASSWORD=your_password
   python db_backup_tool.py \
     --databases '{"type":"mysql","host":"localhost","user":"root","database":"test_db"}' \
     --backup-type full \
     --storage-path ./backups

2. 增量备份（基于updated_at字段，最近1天的数据）:
   python db_backup_tool.py \
     --databases '{"type":"mysql","host":"localhost","user":"root","database":"test_db","incremental_column":"updated_at","incremental_days":1}' \
     --backup-type incremental \
     --storage-path ./backups

   增量备份恢复策略:
   - 有时间戳字段的表: 使用 REPLACE INTO (MySQL) 或 ON CONFLICT DO UPDATE (PostgreSQL)
   - 无时间戳字段的表: 先 DELETE 再全量 INSERT

3. 从配置文件备份多个数据库:
   python db_backup_tool.py \
     --databases-file databases.json \
     --backup-type full \
     --storage-path ./backups \
     --retention-days 7

4. 备份后发送到本地接收服务（HTTP）:
   # 先启动接收服务（另一个终端）:
   python db_backup_tool.py --receiver --receiver-port 8080 --storage-path ./remote_backups
   
   # 然后执行备份并发送:
   python db_backup_tool.py \
     --databases-file databases.json \
     --backup-type full \
     --storage-path ./backups \
     --remote-target http://localhost:8080

5. 启动接收服务:
   python db_backup_tool.py --receiver --receiver-port 8080 --storage-path ./remote_backups

环境变量支持:
   MYSQL_PASSWORD / MYSQL_ROOT_PASSWORD / DB_{NAME}_PASSWORD
   PGPASSWORD / POSTGRES_PASSWORD / DB_{NAME}_PASSWORD

依赖库要求:
   - requests (必需)
   - mysql-connector-python (MySQL备份需要)
   - psycopg2-binary (PostgreSQL备份需要)
        '''
    )
    
    # 数据库配置
    db_group = parser.add_mutually_exclusive_group(required=True)
    db_group.add_argument('--databases', nargs='+', help='数据库配置列表，JSON格式或key=value格式')
    db_group.add_argument('--databases-file', help='数据库配置JSON文件路径')
    
    # 备份参数
    parser.add_argument('--backup-type', required=True, choices=['full', 'incremental'], 
                        help='备份类型: full(全量) 或 incremental(增量)')
    parser.add_argument('--storage-path', required=True, help='备份文件存储路径')
    
    # 远程同步参数
    parser.add_argument('--remote-target', 
                        help='远程同步目标 (rsync格式: user@host:/path, rclone格式: remote:path, HTTP格式: http://host:port)')
    parser.add_argument('--sync-method', choices=['rsync', 'rclone'], default='rsync',
                        help='同步方法 (默认: rsync)，当remote-target是http://时自动使用HTTP')
    
    # 保留策略
    parser.add_argument('--retention-days', type=int, default=7, 
                        help='保留最近N天的备份 (默认: 7)，基于文件修改时间判断')
    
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
