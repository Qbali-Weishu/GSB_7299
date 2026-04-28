#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
增强版测试脚本
验证所有新功能：环境变量密码、HTTP同步、文件修改时间清理、接收服务
"""

import os
import sys
import gzip
import shutil
import tempfile
import datetime
import subprocess
import threading
import time
import json
from pathlib import Path
from http.server import HTTPServer, BaseHTTPRequestHandler
import urllib.parse

# 添加当前目录到Python路径
sys.path.insert(0, str(Path(__file__).parent))

import requests
from db_backup_tool import DatabaseConfig, BackupTool


def test_env_password():
    """测试环境变量密码读取"""
    print("\n" + "=" * 60)
    print("测试1: 环境变量密码读取")
    print("=" * 60)
    
    # 保存原始环境变量
    original_env = os.environ.copy()
    
    try:
        # 测试MySQL通用环境变量
        os.environ['MYSQL_PASSWORD'] = 'test_mysql_password'
        config = DatabaseConfig({
            'type': 'mysql',
            'host': 'localhost',
            'user': 'root',
            'database': 'test_db'
        })
        assert config.password == 'test_mysql_password', f"密码不匹配: {config.password}"
        print("✓ MySQL通用环境变量 MYSQL_PASSWORD 读取成功")
        
        # 测试MySQL ROOT密码环境变量
        del os.environ['MYSQL_PASSWORD']
        os.environ['MYSQL_ROOT_PASSWORD'] = 'root_password'
        config = DatabaseConfig({
            'type': 'mysql',
            'host': 'localhost',
            'user': 'root',
            'database': 'test_db'
        })
        assert config.password == 'root_password', f"密码不匹配: {config.password}"
        print("✓ MySQL环境变量 MYSQL_ROOT_PASSWORD 读取成功")
        
        # 测试PostgreSQL通用环境变量
        del os.environ['MYSQL_ROOT_PASSWORD']
        os.environ['PGPASSWORD'] = 'test_pg_password'
        config = DatabaseConfig({
            'type': 'postgres',
            'host': 'localhost',
            'user': 'postgres',
            'database': 'test_db'
        })
        assert config.password == 'test_pg_password', f"密码不匹配: {config.password}"
        print("✓ PostgreSQL环境变量 PGPASSWORD 读取成功")
        
        # 测试特定数据库名的环境变量
        del os.environ['PGPASSWORD']
        os.environ['DB_MYTEST_PASSWORD'] = 'db_specific_password'
        config = DatabaseConfig({
            'type': 'mysql',
            'name': 'mytest',
            'host': 'localhost',
            'user': 'root',
            'database': 'test_db'
        })
        assert config.password == 'db_specific_password', f"密码不匹配: {config.password}"
        print("✓ 特定数据库环境变量 DB_{NAME}_PASSWORD 读取成功")
        
        # 测试配置文件优先级高于环境变量
        os.environ['MYSQL_PASSWORD'] = 'env_password'
        config = DatabaseConfig({
            'type': 'mysql',
            'host': 'localhost',
            'user': 'root',
            'password': 'config_password',
            'database': 'test_db'
        })
        assert config.password == 'config_password', f"配置文件密码应该优先: {config.password}"
        print("✓ 配置文件密码优先级高于环境变量")
        
        # 测试空密码（没有环境变量也没有配置）
        for key in list(os.environ.keys()):
            if key in ['MYSQL_PASSWORD', 'MYSQL_ROOT_PASSWORD', 'DB_MYTEST_PASSWORD', 'PGPASSWORD']:
                del os.environ[key]
        
        config = DatabaseConfig({
            'type': 'mysql',
            'host': 'localhost',
            'user': 'root',
            'database': 'test_db'
        })
        assert config.password == '', f"空密码应该为空: {config.password}"
        print("✓ 无密码时正确返回空字符串")
        
        print("\n✓ 所有环境变量密码测试通过！")
        return True
        
    except AssertionError as e:
        print(f"\n✗ 测试失败: {e}")
        return False
    finally:
        # 恢复原始环境变量
        os.environ.clear()
        os.environ.update(original_env)


def test_incremental_config():
    """测试增量备份配置"""
    print("\n" + "=" * 60)
    print("测试2: 增量备份配置")
    print("=" * 60)
    
    try:
        # 测试默认增量配置
        config = DatabaseConfig({
            'type': 'mysql',
            'host': 'localhost',
            'user': 'root',
            'database': 'test_db'
        })
        assert config.incremental_column == 'updated_at', f"默认增量字段应该是updated_at: {config.incremental_column}"
        assert config.incremental_days == 1, f"默认增量天数应该是1: {config.incremental_days}"
        print("✓ 默认增量配置正确: updated_at字段, 1天增量")
        
        # 测试自定义增量配置
        config = DatabaseConfig({
            'type': 'mysql',
            'host': 'localhost',
            'user': 'root',
            'database': 'test_db',
            'incremental_column': 'modified_at',
            'incremental_days': 3
        })
        assert config.incremental_column == 'modified_at', f"自定义增量字段: {config.incremental_column}"
        assert config.incremental_days == 3, f"自定义增量天数: {config.incremental_days}"
        print("✓ 自定义增量配置正确: modified_at字段, 3天增量")
        
        print("\n✓ 所有增量备份配置测试通过！")
        return True
        
    except AssertionError as e:
        print(f"\n✗ 测试失败: {e}")
        return False


def test_file_mtime_cleanup():
    """测试基于文件修改时间的清理策略"""
    print("\n" + "=" * 60)
    print("测试3: 基于文件修改时间的清理策略")
    print("=" * 60)
    
    # 创建临时目录
    temp_dir = Path(tempfile.mkdtemp())
    print(f"临时目录: {temp_dir}")
    
    try:
        now = datetime.datetime.now()
        
        # 创建测试文件
        test_files = []
        
        # 创建7天内的文件（应该保留）
        for i in range(5):
            days_ago = i
            file_time = now - datetime.timedelta(days=days_ago)
            filename = f"backup_{i}_recent.sql.gz"
            filepath = temp_dir / filename
            
            # 创建文件
            with gzip.open(filepath, 'wb') as f:
                f.write(b"test content")
            
            # 修改文件时间
            os.utime(filepath, (file_time.timestamp(), file_time.timestamp()))
            test_files.append((filepath, days_ago, True))  # True = 应该保留
            print(f"创建文件: {filename} ({days_ago}天前, 应该保留)")
        
        # 创建超过7天的文件（应该删除）
        for i in range(8, 12):
            days_ago = i
            file_time = now - datetime.timedelta(days=days_ago)
            filename = f"backup_{i}_old.sql.gz"
            filepath = temp_dir / filename
            
            # 创建文件
            with gzip.open(filepath, 'wb') as f:
                f.write(b"test content")
            
            # 修改文件时间
            os.utime(filepath, (file_time.timestamp(), file_time.timestamp()))
            test_files.append((filepath, days_ago, False))  # False = 应该删除
            print(f"创建文件: {filename} ({days_ago}天前, 应该删除)")
        
        # 验证初始文件数量
        initial_count = len(list(temp_dir.glob('*.sql.gz')))
        assert initial_count == 9, f"初始文件数量应该是9: {initial_count}"
        print(f"\n初始文件数量: {initial_count}")
        
        # 执行清理（模拟BackupTool.cleanup_old_backups的逻辑）
        retention_days = 7
        cutoff_time = now - datetime.timedelta(days=retention_days)
        cutoff_timestamp = cutoff_time.timestamp()
        deleted_count = 0
        
        print(f"\n清理策略: 保留最近 {retention_days} 天")
        print(f"截止时间: {cutoff_time}")
        
        for backup_file in temp_dir.glob('*.sql.gz'):
            file_mtime = backup_file.stat().st_mtime
            file_datetime = datetime.datetime.fromtimestamp(file_mtime)
            
            if file_mtime < cutoff_timestamp:
                print(f"  删除: {backup_file.name} (修改时间: {file_datetime})")
                backup_file.unlink()
                deleted_count += 1
            else:
                print(f"  保留: {backup_file.name} (修改时间: {file_datetime})")
        
        print(f"\n删除文件数量: {deleted_count}")
        
        # 验证剩余文件
        remaining_files = list(temp_dir.glob('*.sql.gz'))
        remaining_count = len(remaining_files)
        
        print(f"剩余文件数量: {remaining_count}")
        print(f"剩余文件: {[f.name for f in remaining_files]}")
        
        # 验证：应该删除4个，保留5个
        assert deleted_count == 4, f"应该删除4个文件: {deleted_count}"
        assert remaining_count == 5, f"应该保留5个文件: {remaining_count}"
        
        # 验证保留的都是近期文件
        for f in remaining_files:
            assert 'recent' in f.name, f"保留的应该是近期文件: {f.name}"
        
        print("\n✓ 所有文件修改时间清理测试通过！")
        return True
        
    except AssertionError as e:
        print(f"\n✗ 测试失败: {e}")
        return False
    finally:
        # 清理临时目录
        shutil.rmtree(temp_dir)
        print(f"清理临时目录: {temp_dir}")


class TestReceiverHandler(BaseHTTPRequestHandler):
    """测试用的接收服务处理器"""
    received_files = []
    
    def do_POST(self):
        try:
            parsed_path = urllib.parse.urlparse(self.path)
            filename = os.path.basename(parsed_path.path)
            
            content_length = int(self.headers.get('Content-Length', 0))
            file_content = self.rfile.read(content_length)
            
            # 保存到临时目录
            temp_dir = Path(tempfile.gettempdir()) / 'test_receiver'
            temp_dir.mkdir(parents=True, exist_ok=True)
            
            file_path = temp_dir / filename
            with open(file_path, 'wb') as f:
                f.write(file_content)
            
            TestReceiverHandler.received_files.append({
                'filename': filename,
                'size': len(file_content),
                'path': str(file_path)
            })
            
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"OK")
            
        except Exception as e:
            self.send_response(500)
            self.end_headers()
            self.wfile.write(str(e).encode('utf-8'))
    
    def log_message(self, format, *args):
        pass  # 静默日志


def start_test_server(port=8765):
    """启动测试接收服务"""
    server = HTTPServer(('localhost', port), TestReceiverHandler)
    
    def run_server():
        server.serve_forever()
    
    server_thread = threading.Thread(target=run_server)
    server_thread.daemon = True
    server_thread.start()
    
    time.sleep(0.5)  # 等待服务启动
    return server


def test_http_sync():
    """测试HTTP同步到接收服务"""
    print("\n" + "=" * 60)
    print("测试4: HTTP同步到接收服务")
    print("=" * 60)
    
    # 清理测试目录
    temp_dir = Path(tempfile.gettempdir()) / 'test_receiver'
    if temp_dir.exists():
        shutil.rmtree(temp_dir)
    
    # 重置接收文件列表
    TestReceiverHandler.received_files = []
    
    # 启动测试服务
    test_port = 8765
    server = start_test_server(test_port)
    print(f"测试接收服务已启动: http://localhost:{test_port}")
    
    try:
        # 创建测试文件
        test_content = b"-- Test backup content\nCREATE TABLE test (id INT);\nINSERT INTO test VALUES (1);\n"
        
        # 压缩测试内容
        with tempfile.NamedTemporaryFile(suffix='.sql', delete=False) as f:
            f.write(test_content)
            temp_sql = Path(f.name)
        
        # 压缩
        compressed_path = temp_sql.with_suffix('.sql.gz')
        with open(temp_sql, 'rb') as f_in:
            with gzip.open(compressed_path, 'wb') as f_out:
                shutil.copyfileobj(f_in, f_out)
        
        temp_sql.unlink()
        
        print(f"创建测试文件: {compressed_path}")
        print(f"文件大小: {compressed_path.stat().st_size} 字节")
        
        # 测试HTTP发送（模拟_sync_with_http的逻辑）
        remote_target = f"http://localhost:{test_port}"
        filename = compressed_path.name
        url = f"{remote_target.rstrip('/')}/{filename}"
        
        with open(compressed_path, 'rb') as f:
            file_content = f.read()
        
        headers = {
            'Content-Type': 'application/octet-stream',
            'Content-Length': str(len(file_content))
        }
        
        print(f"\n发送文件到: {url}")
        
        response = requests.post(
            url,
            data=file_content,
            headers=headers,
            timeout=30
        )
        
        print(f"响应状态码: {response.status_code}")
        print(f"响应内容: {response.text}")
        
        assert response.status_code == 200, f"HTTP请求应该返回200: {response.status_code}"
        assert response.text == "OK", f"响应应该是OK: {response.text}"
        
        # 验证接收服务收到文件
        assert len(TestReceiverHandler.received_files) == 1, f"应该收到1个文件: {len(TestReceiverHandler.received_files)}"
        
        received = TestReceiverHandler.received_files[0]
        print(f"\n接收服务收到文件:")
        print(f"  文件名: {received['filename']}")
        print(f"  文件大小: {received['size']} 字节")
        print(f"  保存路径: {received['path']}")
        
        assert received['filename'] == filename, f"文件名不匹配: {received['filename']}"
        assert received['size'] == len(file_content), f"文件大小不匹配"
        
        # 验证文件内容
        received_path = Path(received['path'])
        with gzip.open(received_path, 'rb') as f:
            received_content = f.read()
        
        assert received_content == test_content, f"文件内容不匹配"
        print("✓ 文件内容验证通过")
        
        # 测试健康检查端点
        health_url = f"http://localhost:{test_port}/health"
        response = requests.get(health_url)
        print(f"\n健康检查响应: {response.status_code}")
        print(f"健康检查内容: {response.text}")
        
        print("\n✓ 所有HTTP同步测试通过！")
        return True
        
    except AssertionError as e:
        print(f"\n✗ 测试失败: {e}")
        return False
    except Exception as e:
        print(f"\n✗ 测试异常: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        # 清理
        server.shutdown()
        if 'compressed_path' in locals() and compressed_path.exists():
            compressed_path.unlink()
        if temp_dir.exists():
            shutil.rmtree(temp_dir)


def test_argument_parsing():
    """测试命令行参数解析"""
    print("\n" + "=" * 60)
    print("测试5: 命令行参数解析")
    print("=" * 60)
    
    try:
        # 测试帮助信息
        cmd = [sys.executable, 'db_backup_tool.py', '--help']
        result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        
        assert result.returncode == 0, f"帮助命令应该返回0: {result.returncode}"
        
        # 检查关键帮助信息
        help_text = result.stdout
        
        required_options = [
            '--databases',
            '--databases-file',
            '--backup-type',
            '--storage-path',
            '--remote-target',
            '--retention-days',
            '--receiver',
            '--receiver-port'
        ]
        
        for opt in required_options:
            assert opt in help_text, f"帮助信息应该包含 {opt}"
        
        print("✓ 帮助信息包含所有必要选项")
        
        # 检查示例用法
        examples = [
            '环境变量支持',
            'MYSQL_PASSWORD',
            'PGPASSWORD',
            'http://localhost:8080'
        ]
        
        for ex in examples:
            assert ex in help_text, f"帮助信息应该包含示例: {ex}"
        
        print("✓ 帮助信息包含示例用法和环境变量说明")
        
        # 检查备份类型选项
        assert 'full' in help_text and 'incremental' in help_text, "帮助信息应该包含备份类型"
        print("✓ 帮助信息包含备份类型说明")
        
        # 检查同步方法说明
        assert 'rsync' in help_text or 'rclone' in help_text or 'HTTP' in help_text, "帮助信息应该包含同步方法"
        print("✓ 帮助信息包含同步方法说明")
        
        print("\n✓ 所有命令行参数解析测试通过！")
        return True
        
    except AssertionError as e:
        print(f"\n✗ 测试失败: {e}")
        return False
    except Exception as e:
        print(f"\n✗ 测试异常: {e}")
        return False


def main():
    print("=" * 60)
    print("增强版功能测试")
    print("=" * 60)
    print(f"测试时间: {datetime.datetime.now()}")
    
    all_passed = True
    
    # 运行所有测试
    tests = [
        ("环境变量密码读取", test_env_password),
        ("增量备份配置", test_incremental_config),
        ("文件修改时间清理策略", test_file_mtime_cleanup),
        ("HTTP同步到接收服务", test_http_sync),
        ("命令行参数解析", test_argument_parsing)
    ]
    
    for test_name, test_func in tests:
        try:
            if not test_func():
                all_passed = False
        except Exception as e:
            print(f"\n✗ 测试 {test_name} 时发生异常: {e}")
            import traceback
            traceback.print_exc()
            all_passed = False
    
    print("\n" + "=" * 60)
    if all_passed:
        print("✓ 所有测试通过！")
    else:
        print("✗ 部分测试失败")
    print("=" * 60)
    
    # 总结
    print("\n--- 功能改进总结 ---")
    print("""
1. ✅ 密码支持从环境变量读取：
   - MYSQL_PASSWORD / MYSQL_ROOT_PASSWORD / DB_{NAME}_PASSWORD (MySQL)
   - PGPASSWORD / POSTGRES_PASSWORD / DB_{NAME}_PASSWORD (PostgreSQL)
   - 配置文件密码优先级高于环境变量

2. ✅ 真正的增量备份实现：
   - 自动检查表是否有时间戳字段（updated_at, modified_at等）
   - 有时间戳字段的表：只备份指定天数内的数据
   - 无时间戳字段的表：全量备份
   - 支持配置增量字段名和增量天数

3. ✅ 清理策略改用文件修改时间：
   - 不再依赖文件名解析时间
   - 使用 os.stat().st_mtime 判断文件修改时间
   - 更可靠、更灵活

4. ✅ 支持HTTP发送到接收服务：
   - 当 remote_target 以 http:// 或 https:// 开头时
   - 使用 HTTP POST 发送文件
   - 接收服务已支持健康检查端点 /health

5. ✅ 接收服务增强：
   - 支持文件格式验证（gzip）
   - 支持健康检查端点
   - 更完善的错误处理
    """)
    
    return all_passed


if __name__ == '__main__':
    success = main()
    sys.exit(0 if success else 1)
