import pytest
import pandas as pd
import os
from src.infra.adapters.storage.local_storage_adapter import LocalStorageAdapter

def test_local_storage_load_dataframe_reads_existing_excel_file(tmp_path):
    """LocalStorageAdapter가 실제 파일 시스템의 Excel 파일을 DataFrame으로 로드하는지 검증"""
    # Given
    # tmp_path는 pytest가 제공하는 임시 디렉토리 (테스트 후 자동 삭제됨)
    df = pd.DataFrame({'col1': [1, 2], 'col2': ['a', 'b']})
    excel_dir = tmp_path / "test_folder"
    excel_dir.mkdir()
    df.to_excel(excel_dir / "data.xlsx", index=False)

    adapter = LocalStorageAdapter(base_path=str(tmp_path))

    # When
    loaded_df = adapter.load_dataframe("test_folder/data.xlsx")

    # Then
    assert not loaded_df.empty
    assert len(loaded_df) == 2
    assert loaded_df['col1'].iloc[0] == 1

def test_local_storage_path_exists(tmp_path):
    """파일 존재 여부 확인 기능 검증"""
    # Given
    adapter = LocalStorageAdapter(base_path=str(tmp_path))
    file_path = "check_exists.txt"
    full_path = tmp_path / file_path
    
    # 파일 생성
    full_path.write_text("content", encoding="utf-8")
    
    # When & Then
    assert adapter.path_exists(file_path) is True
    assert adapter.path_exists("non_existent_file.txt") is False

def test_local_storage_put_and_get_file(tmp_path):
    """바이트 데이터 저장 및 로드 검증"""
    # Given
    adapter = LocalStorageAdapter(base_path=str(tmp_path))
    file_path = "binary.dat"
    data = b"\x00\x01\x02"
    
    # When
    adapter.put_file(file_path, data)
    
    # Then
    loaded_data = adapter.get_file(file_path)
    assert loaded_data == data

def test_local_storage_put_file_leaves_no_tmp_file_behind(tmp_path):
    """put_file()이 원자적 쓰기(.tmp + os.replace) 후 임시 파일을 남기지 않는지 검증"""
    adapter = LocalStorageAdapter(base_path=str(tmp_path))
    file_path = "binary.dat"

    adapter.put_file(file_path, b"data")

    full_path = tmp_path / file_path
    tmp_leftover = full_path.with_suffix(full_path.suffix + ".tmp")
    assert full_path.exists()
    assert not tmp_leftover.exists()


def test_local_storage_put_file_overwrite_preserves_old_content_on_failure(tmp_path, monkeypatch):
    """쓰기 도중 실패해도 기존 파일이 손상되지 않아야 한다(원자적 교체)."""
    adapter = LocalStorageAdapter(base_path=str(tmp_path))
    file_path = "binary.dat"
    adapter.put_file(file_path, b"original")

    def broken_replace(*args, **kwargs):
        raise OSError("simulated failure")

    monkeypatch.setattr("src.infra.adapters.storage.local_storage_adapter.os.replace", broken_replace)

    ok = adapter.put_file(file_path, b"new-content")

    assert ok is False
    assert adapter.get_file(file_path) == b"original"


def test_local_storage_ensure_directory(tmp_path):
    """디렉토리 생성 검증"""
    # Given
    adapter = LocalStorageAdapter(base_path=str(tmp_path))
    dir_path = "deep/nested/dir"
    
    # When
    adapter.ensure_directory(dir_path)
    
    # Then
    full_path = tmp_path / "deep" / "nested" / "dir"
    assert full_path.exists()
    assert full_path.is_dir()
