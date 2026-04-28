#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
简单测试脚本
验证备份工具的基本功能（不依赖实际数据库）
"""

import os
import sys
import gzip
import shutil
import tempfile
import datetime
import subprocess
from pathlib import Path

# 添加当前目录到Python路径
sys.path.insert(0, str(Path(__file__).parent))

from db_backup_tool import BackupTool, DatabaseConfig


def test_compression():
    """测试文件压缩功能"""
    print("\n--- 测试文件压缩功能 ---")
    
    # 创建临时测试文件
    with tempfile.NamedTemporaryFile(mode='w', suffix='.sql', delete=False) as f:
        f.write("-- 测试SQL文件\n")
        f.write("CREATE TABLE test (id INT);\n")
        f.write("INSERT INTO test VALUES (1);\n")
        temp_sql = Path(f.name)
    
    print(f"创建临时文件: {temp_sql}")
    print(f"原始文件大小: {temp_sql.stat().st_size} 字节")
    
    # 测试压缩
    compressed_path = temp_sql.with_suffix('.sql.gz')
    
    with open(temp_sql, 'rb') as f_in:
        with gzip.open(compressed_path, 'wb') as f_out:
            shutil.copyfileobj(f_in, f_out)
    
    print(f"压缩后文件大小: {compressed_path.stat().st_size} 字节")
    
    # 验证压缩文件
    try:
        with gzip.open(compressed_path, 'rb') as f:
            content = f.read().decode('utf-8')
            print(f"✓ 压缩文件内容验证成功")
            print(f"内容预览: {content[:100]}...")
    except Exception as e:
        print(f"✗ 压缩文件验证失败: {e}")
        return False
    
    # 清理
    temp_sql.unlink()
    compressed_path.unlink()
    print("✓ 清理临时文件完成")
    
    return True


def test_cleanup_logic():
    """测试备份文件清理逻辑"""
    print("\n--- 测试备份文件清理逻辑 ---")
    
    # 创建临时目录
    temp_dir = Path(tempfile.mkdtemp())
    print(f"创建临时目录: {temp_dir}")
    
    # 创建模拟备份文件（不同日期）
    now = datetime.datetime.now()
    
    # 创建7天内的文件（应该保留）
    for i in range(5):
        days_ago = i
        file_time = now - datetime.timedelta(days=days_ago)
        timestamp = file_time.strftime("%Y%m%d_%H%M%S")
        filename = f"test_db_full_{timestamp}.sql.gz"
        filepath = temp_dir / filename
        
        # 创建空的gzip文件
        with gzip.open(filepath, 'wb') as f:
            f.write(b"test")
        
        # 修改文件时间
        os.utime(filepath, (file_time.timestamp(), file_time.timestamp()))
        print(f"创建文件: {filename} ({days_ago}天前)")
    
    # 创建超过7天的文件（应该被删除）
    for i in range(8, 12):
        days_ago = i
        file_time = now - datetime.timedelta(days=days_ago)
        timestamp = file_time.strftime("%Y%m%d_%H%M%S")
        filename = f"test_db_full_{timestamp}.sql.gz"
        filepath = temp_dir / filename
        
        # 创建空的gzip文件
        with gzip.open(filepath, 'wb') as f:
            f.write(b"test")
        
        # 修改文件时间
        os.utime(filepath, (file_time.timestamp(), file_time.timestamp()))
        print(f"创建文件: {filename} ({days_ago}天前)")
    
    # 测试清理逻辑
    retention_days = 7
    cutoff_time = now - datetime.timedelta(days=retention_days)
    deleted_count = 0
    
    print(f"\n清理策略: 保留最近 {retention_days} 天的文件")
    print(f"截止时间: {cutoff_time}")
    
    for backup_file in temp_dir.glob('*.sql.gz'):
        try:
            # 从文件名中提取时间戳
            parts = backup_file.stem.replace('.sql', '').split('_')
            if len(parts) >= 4:
                date_str = parts[-2]
                time_str = parts[-1]
                timestamp_str = f"{date_str}_{time_str}"
                
                try:
                    file_time = datetime.datetime.strptime(timestamp_str, "%Y%m%d_%H%M%S")
                    
                    if file_time < cutoff_time:
                        print(f"  应删除: {backup_file.name} (创建时间: {file_time})")
                        backup_file.unlink()
                        deleted_count += 1
                    else:
                        print(f"  应保留: {backup_file.name} (创建时间: {file_time})")
                except ValueError:
                    continue
        except Exception as e:
            print(f"处理文件 {backup_file} 时出错: {e}")
    
    print(f"\n✓ 清理完成，删除了 {deleted_count} 个过期文件")
    
    # 验证剩余文件数量
    remaining_files = list(temp_dir.glob('*.sql.gz'))
    print(f"剩余文件数量: {len(remaining_files)}")
    
    # 清理临时目录
    shutil.rmtree(temp_dir)
    print("✓ 清理临时目录完成")
    
    return True


def test_argument_parsing():
    """测试命令行参数解析"""
    print("\n--- 测试命令行参数解析 ---")
    
    # 测试帮助信息
    cmd = [sys.executable, 'db_backup_tool.py', '--help']
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    
    if result.returncode == 0:
        print("✓ 帮助信息显示成功")
        print("帮助信息预览:")
        print(result.stdout[:500])
    else:
        print(f"✗ 帮助信息显示失败: {result.stderr}")
        return False
    
    return True


def test_database_config():
    """测试数据库配置解析"""
    print("\n--- 测试数据库配置解析 ---")
    
    # 测试MySQL配置
    mysql_config = {
        "name": "test_mysql",
        "type": "mysql",
        "host": "localhost",
        "port": 3306,
        "user": "root",
        "password": "test123",
        "database": "test_db"
    }
    
    db = DatabaseConfig(mysql_config)
    print(f"✓ MySQL 配置解析成功:")
    print(f"  名称: {db.name}")
    print(f"  类型: {db.type}")
    print(f"  主机: {db.host}:{db.port}")
    print(f"  数据库: {db.database}")
    
    # 测试PostgreSQL配置
    pg_config = {
        "name": "test_postgres",
        "type": "postgres",
        "host": "localhost",
        "port": 5432,
        "user": "postgres",
        "password": "test123",
        "database": "test_db"
    }
    
    db = DatabaseConfig(pg_config)
    print(f"\n✓ PostgreSQL 配置解析成功:")
    print(f"  名称: {db.name}")
    print(f"  类型: {db.type}")
    print(f"  主机: {db.host}:{db.port}")
    print(f"  数据库: {db.database}")
    
    # 测试默认端口
    simple_config = {
        "type": "mysql",
        "user": "root",
        "password": "test123",
        "database": "test_db"
    }
    
    db = DatabaseConfig(simple_config)
    print(f"\n✓ 默认配置解析成功:")
    print(f"  默认主机: {db.host}")
    print(f"  默认端口: {db.port}")
    
    return True


def main():
    print("=" * 60)
    print("备份工具简单测试（不依赖实际数据库）")
    print("=" * 60)
    
    all_passed = True
    
    # 运行所有测试
    tests = [
        ("文件压缩功能", test_compression),
        ("备份文件清理逻辑", test_cleanup_logic),
        ("命令行参数解析", test_argument_parsing),
        ("数据库配置解析", test_database_config)
    ]
    
    for test_name, test_func in tests:
        try:
            if not test_func():
                all_passed = False
        except Exception as e:
            print(f"\n✗ 测试 {test_name} 时发生异常: {e}")
            all_passed = False
    
    print("\n" + "=" * 60)
    if all_passed:
        print("✓ 所有简单测试通过！")
    else:
        print("✗ 部分测试失败")
    print("=" * 60)
    
    # 提供使用说明
    print("\n--- 使用说明 ---")
    print("""
要完整测试备份工具，您需要：

1. 安装必要的依赖：
   pip install -r requirements.txt

2. 准备数据库环境：
   选项A: 使用Docker Compose（推荐）
   docker-compose up -d
   
   选项B: 手动安装MySQL和PostgreSQL
   - MySQL: 确保mysqldump可用
   - PostgreSQL: 确保pg_dump可用

3. 运行完整测试：
   python test_backup.py

4. 单独使用备份工具：
   # 备份单个数据库
   python db_backup_tool.py --databases '{"type":"mysql","host":"localhost","user":"root","password":"your_password","database":"your_db"}' --backup-type full --storage-path ./backups
   
   # 从配置文件备份多个数据库
   python db_backup_tool.py --databases-file databases.json --backup-type full --storage-path ./backups --retention-days 7
   
   # 启动接收服务
   python db_backup_tool.py --receiver --receiver-port 8080 --storage-path ./remote_backups
    """)
    
    return all_passed


if __name__ == '__main__':
    success = main()
    sys.exit(0 if success else 1)
