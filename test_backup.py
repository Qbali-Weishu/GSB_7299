#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
备份工具测试验证脚本
用于测试备份、同步和恢复功能
"""

import os
import sys
import subprocess
import gzip
import shutil
import tempfile
import datetime
import json
from pathlib import Path
import mysql.connector
import psycopg2
from mysql.connector import Error as MySQLError
from psycopg2 import OperationalError as PgSQLError

# 配置
BACKUP_TOOL = Path(__file__).parent / "db_backup_tool.py"
STORAGE_PATH = Path(__file__).parent / "backups"
REMOTE_STORAGE_PATH = Path(__file__).parent / "remote_backups"
DATABASES_CONFIG = Path(__file__).parent / "databases.json"

# 测试数据库配置
MYSQL_CONFIG = {
    'host': 'localhost',
    'port': 3306,
    'user': 'root',
    'password': 'root123456',
    'database': 'test_db'
}

POSTGRES_CONFIG = {
    'host': 'localhost',
    'port': 5432,
    'user': 'postgres',
    'password': 'postgres123456',
    'database': 'test_db'
}


def check_mysql_connection():
    """检查MySQL连接"""
    try:
        connection = mysql.connector.connect(**MYSQL_CONFIG)
        if connection.is_connected():
            cursor = connection.cursor()
            cursor.execute("SELECT VERSION()")
            version = cursor.fetchone()
            print(f"✓ MySQL 连接成功，版本: {version[0]}")
            cursor.close()
            connection.close()
            return True
    except MySQLError as e:
        print(f"✗ MySQL 连接失败: {e}")
        return False


def check_postgres_connection():
    """检查PostgreSQL连接"""
    try:
        connection = psycopg2.connect(**POSTGRES_CONFIG)
        cursor = connection.cursor()
        cursor.execute("SELECT version()")
        version = cursor.fetchone()
        print(f"✓ PostgreSQL 连接成功，版本: {version[0].split()[1]}")
        cursor.close()
        connection.close()
        return True
    except PgSQLError as e:
        print(f"✗ PostgreSQL 连接失败: {e}")
        return False


def insert_test_data():
    """插入额外的测试数据"""
    print("\n--- 插入额外测试数据 ---")
    
    # MySQL
    try:
        connection = mysql.connector.connect(**MYSQL_CONFIG)
        cursor = connection.cursor()
        
        # 插入更多用户
        extra_users = [
            ('test_user_1', 'test1@example.com'),
            ('test_user_2', 'test2@example.com'),
            ('test_user_3', 'test3@example.com')
        ]
        
        cursor.executemany(
            "INSERT IGNORE INTO users (username, email) VALUES (%s, %s)",
            extra_users
        )
        
        # 插入更多订单
        extra_orders = [
            (5, 'ORD20260428001', 9999.00, 'pending'),
            (6, 'ORD20260428002', 2999.00, 'paid'),
            (7, 'ORD20260428003', 5999.00, 'shipped')
        ]
        
        cursor.executemany(
            "INSERT IGNORE INTO orders (user_id, order_number, total_amount, status) VALUES (%s, %s, %s, %s)",
            extra_orders
        )
        
        connection.commit()
        print(f"✓ MySQL 插入了 {cursor.rowcount} 条测试数据")
        cursor.close()
        connection.close()
    except Exception as e:
        print(f"✗ MySQL 插入测试数据失败: {e}")
    
    # PostgreSQL
    try:
        connection = psycopg2.connect(**POSTGRES_CONFIG)
        cursor = connection.cursor()
        
        # 插入更多用户
        extra_users = [
            ('test_user_1', 'test1@example.com'),
            ('test_user_2', 'test2@example.com'),
            ('test_user_3', 'test3@example.com')
        ]
        
        for user in extra_users:
            try:
                cursor.execute(
                    "INSERT INTO users (username, email) VALUES (%s, %s)",
                    user
                )
            except Exception:
                connection.rollback()
        
        # 插入更多订单
        extra_orders = [
            (5, 'ORD20260428001', 9999.00, 'pending'),
            (6, 'ORD20260428002', 2999.00, 'paid'),
            (7, 'ORD20260428003', 5999.00, 'shipped')
        ]
        
        for order in extra_orders:
            try:
                cursor.execute(
                    "INSERT INTO orders (user_id, order_number, total_amount, status) VALUES (%s, %s, %s, %s)",
                    order
                )
            except Exception:
                connection.rollback()
        
        connection.commit()
        print(f"✓ PostgreSQL 插入了额外测试数据")
        cursor.close()
        connection.close()
    except Exception as e:
        print(f"✗ PostgreSQL 插入测试数据失败: {e}")


def run_backup():
    """运行备份工具"""
    print("\n--- 运行备份工具 ---")
    
    # 确保备份目录存在
    STORAGE_PATH.mkdir(parents=True, exist_ok=True)
    REMOTE_STORAGE_PATH.mkdir(parents=True, exist_ok=True)
    
    # 构建命令
    cmd = [
        sys.executable,
        str(BACKUP_TOOL),
        '--databases-file', str(DATABASES_CONFIG),
        '--backup-type', 'full',
        '--storage-path', str(STORAGE_PATH),
        '--retention-days', '7'
    ]
    
    print(f"执行命令: {' '.join(cmd)}")
    
    try:
        result = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True
        )
        
        print("STDOUT:")
        print(result.stdout)
        
        if result.stderr:
            print("STDERR:")
            print(result.stderr)
        
        if result.returncode == 0:
            print("✓ 备份工具执行成功")
            return True
        else:
            print(f"✗ 备份工具执行失败，返回码: {result.returncode}")
            return False
            
    except Exception as e:
        print(f"✗ 执行备份工具时出错: {e}")
        return False


def check_backup_files():
    """检查备份文件是否生成"""
    print("\n--- 检查备份文件 ---")
    
    if not STORAGE_PATH.exists():
        print("✗ 备份目录不存在")
        return False
    
    # 查找 .sql.gz 文件
    backup_files = list(STORAGE_PATH.glob('*.sql.gz'))
    
    if not backup_files:
        print("✗ 未找到备份文件")
        return False
    
    print(f"✓ 找到 {len(backup_files)} 个备份文件:")
    for file in backup_files:
        size_mb = file.stat().st_size / (1024 * 1024)
        print(f"  - {file.name} ({size_mb:.2f} MB)")
        
        # 验证 gzip 文件完整性
        try:
            with gzip.open(file, 'rb') as f:
                # 读取前100个字符验证
                content = f.read(100)
                if content:
                    print(f"    ✓ 文件格式有效")
        except Exception as e:
            print(f"    ✗ 文件格式无效: {e}")
    
    return True


def test_restore_mysql(backup_file: Path):
    """测试MySQL恢复"""
    print(f"\n--- 测试 MySQL 恢复 ---")
    
    # 创建临时数据库
    temp_db_name = f"test_restore_{datetime.datetime.now().strftime('%Y%m%d%H%M%S')}"
    
    try:
        # 连接到MySQL服务器（不指定数据库）
        connection = mysql.connector.connect(
            host=MYSQL_CONFIG['host'],
            port=MYSQL_CONFIG['port'],
            user=MYSQL_CONFIG['user'],
            password=MYSQL_CONFIG['password']
        )
        cursor = connection.cursor()
        
        # 创建临时数据库
        cursor.execute(f"CREATE DATABASE {temp_db_name}")
        print(f"✓ 创建临时数据库: {temp_db_name}")
        
        # 解压备份文件
        with tempfile.NamedTemporaryFile(mode='w', suffix='.sql', delete=False) as temp_sql:
            with gzip.open(backup_file, 'rb') as f_in:
                temp_sql.write(f_in.read().decode('utf-8'))
            temp_sql_path = temp_sql.name
        
        print(f"✓ 解压备份文件到: {temp_sql_path}")
        
        # 使用mysql命令恢复
        cmd = [
            'mysql',
            f'--host={MYSQL_CONFIG["host"]}',
            f'--port={MYSQL_CONFIG["port"]}',
            f'--user={MYSQL_CONFIG["user"]}',
            f'--password={MYSQL_CONFIG["password"]}',
            temp_db_name
        ]
        
        with open(temp_sql_path, 'r', encoding='utf-8') as f:
            result = subprocess.run(
                cmd,
                stdin=f,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True
            )
        
        if result.returncode != 0:
            print(f"✗ 恢复失败: {result.stderr}")
            return False
        
        print("✓ 恢复成功")
        
        # 验证数据
        connection.database = temp_db_name
        cursor = connection.cursor()
        
        # 检查表
        cursor.execute("SHOW TABLES")
        tables = cursor.fetchall()
        print(f"✓ 恢复的表: {[t[0] for t in tables]}")
        
        # 验证数据量
        for table in ['users', 'orders', 'products']:
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            count = cursor.fetchone()[0]
            print(f"  - {table}: {count} 条记录")
        
        # 清理临时数据库
        cursor.execute(f"DROP DATABASE IF EXISTS {temp_db_name}")
        print(f"✓ 清理临时数据库: {temp_db_name}")
        
        # 清理临时文件
        os.unlink(temp_sql_path)
        
        cursor.close()
        connection.close()
        
        return True
        
    except Exception as e:
        print(f"✗ MySQL 恢复测试失败: {e}")
        return False


def test_restore_postgres(backup_file: Path):
    """测试PostgreSQL恢复"""
    print(f"\n--- 测试 PostgreSQL 恢复 ---")
    
    # 创建临时数据库
    temp_db_name = f"test_restore_{datetime.datetime.now().strftime('%Y%m%d%H%M%S')}"
    
    try:
        # 连接到PostgreSQL服务器（连接到postgres数据库）
        connection = psycopg2.connect(
            host=POSTGRES_CONFIG['host'],
            port=POSTGRES_CONFIG['port'],
            user=POSTGRES_CONFIG['user'],
            password=POSTGRES_CONFIG['password'],
            database='postgres'
        )
        connection.autocommit = True
        cursor = connection.cursor()
        
        # 创建临时数据库
        cursor.execute(f"CREATE DATABASE {temp_db_name}")
        print(f"✓ 创建临时数据库: {temp_db_name}")
        
        # 解压备份文件
        with tempfile.NamedTemporaryFile(mode='w', suffix='.sql', delete=False) as temp_sql:
            with gzip.open(backup_file, 'rb') as f_in:
                temp_sql.write(f_in.read().decode('utf-8'))
            temp_sql_path = temp_sql.name
        
        print(f"✓ 解压备份文件到: {temp_sql_path}")
        
        # 使用psql命令恢复
        env = os.environ.copy()
        env['PGPASSWORD'] = POSTGRES_CONFIG['password']
        
        cmd = [
            'psql',
            f'--host={POSTGRES_CONFIG["host"]}',
            f'--port={POSTGRES_CONFIG["port"]}',
            f'--username={POSTGRES_CONFIG["user"]}',
            '-d', temp_db_name,
            '-f', temp_sql_path
        ]
        
        result = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env
        )
        
        if result.returncode != 0:
            print(f"✗ 恢复失败: {result.stderr}")
            return False
        
        print("✓ 恢复成功")
        
        # 验证数据
        connection.close()
        connection = psycopg2.connect(
            host=POSTGRES_CONFIG['host'],
            port=POSTGRES_CONFIG['port'],
            user=POSTGRES_CONFIG['user'],
            password=POSTGRES_CONFIG['password'],
            database=temp_db_name
        )
        cursor = connection.cursor()
        
        # 检查表
        cursor.execute("""
            SELECT tablename FROM pg_tables 
            WHERE schemaname = 'public'
        """)
        tables = cursor.fetchall()
        print(f"✓ 恢复的表: {[t[0] for t in tables]}")
        
        # 验证数据量
        for table in ['users', 'orders', 'products']:
            try:
                cursor.execute(f"SELECT COUNT(*) FROM {table}")
                count = cursor.fetchone()[0]
                print(f"  - {table}: {count} 条记录")
            except Exception:
                print(f"  - {table}: 不存在")
        
        # 清理临时数据库
        connection.close()
        connection = psycopg2.connect(
            host=POSTGRES_CONFIG['host'],
            port=POSTGRES_CONFIG['port'],
            user=POSTGRES_CONFIG['user'],
            password=POSTGRES_CONFIG['password'],
            database='postgres'
        )
        connection.autocommit = True
        cursor = connection.cursor()
        
        # 断开所有连接
        cursor.execute(f"""
            SELECT pg_terminate_backend(pid) 
            FROM pg_stat_activity 
            WHERE datname = '{temp_db_name}' AND pid <> pg_backend_pid()
        """)
        
        cursor.execute(f"DROP DATABASE IF EXISTS {temp_db_name}")
        print(f"✓ 清理临时数据库: {temp_db_name}")
        
        # 清理临时文件
        os.unlink(temp_sql_path)
        
        cursor.close()
        connection.close()
        
        return True
        
    except Exception as e:
        print(f"✗ PostgreSQL 恢复测试失败: {e}")
        return False


def main():
    print("=" * 60)
    print("数据库备份工具测试验证")
    print("=" * 60)
    
    # 1. 检查数据库连接
    print("\n--- 检查数据库连接 ---")
    mysql_ok = check_mysql_connection()
    postgres_ok = check_postgres_connection()
    
    if not mysql_ok and not postgres_ok:
        print("\n✗ 没有可用的数据库连接，请先启动数据库服务")
        print("提示: 运行 'docker-compose up -d' 启动测试数据库")
        sys.exit(1)
    
    # 2. 插入测试数据
    insert_test_data()
    
    # 3. 运行备份
    backup_ok = run_backup()
    
    if not backup_ok:
        print("\n✗ 备份执行失败")
        sys.exit(1)
    
    # 4. 检查备份文件
    files_ok = check_backup_files()
    
    if not files_ok:
        print("\n✗ 备份文件检查失败")
        sys.exit(1)
    
    # 5. 测试恢复
    print("\n" + "=" * 60)
    print("恢复验证测试")
    print("=" * 60)
    
    backup_files = list(STORAGE_PATH.glob('*.sql.gz'))
    
    for backup_file in backup_files:
        filename = backup_file.name.lower()
        
        if 'mysql' in filename:
            test_restore_mysql(backup_file)
        elif 'postgres' in filename:
            test_restore_postgres(backup_file)
    
    print("\n" + "=" * 60)
    print("测试完成")
    print("=" * 60)


if __name__ == '__main__':
    main()
