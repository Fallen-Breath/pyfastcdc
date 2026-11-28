import io
import math
import mmap
import os
import sys
from pathlib import Path
from typing import Callable, Union, Optional, ClassVar, Dict, Any, Tuple

from pyfastcdc.common import BinaryStreamReader

ReadintoFunc = Callable[[memoryview], int]


def logarithm2(value: int) -> int:
	# The same as the nlfiedler/fastcdc-rs v4.0.1 Rust implementation: (value as f64).log2().round() as u32
	if value < 0:
		raise ValueError(f'value must be non-negative, got {value}')
	if value == 0:
		return 0
	return math.floor(math.log2(value) + 0.5)


def create_memoryview_from_buffer(buf: Union[bytes, bytearray, memoryview]) -> memoryview:
	if isinstance(buf, (bytes, bytearray, memoryview)):
		return memoryview(buf)
	raise TypeError('buf must be bytes or bytearray')


def create_readinto_func(stream: BinaryStreamReader) -> ReadintoFunc:
	readinto_func: ReadintoFunc = getattr(stream, 'readinto', None)
	if readinto_func is not None and callable(readinto_func):
		return readinto_func

	read_func = getattr(stream, 'read', None)
	if read_func is not None and callable(read_func):
		def readinto_using_read(dest_buf: memoryview) -> int:
			read_buf = read_func(len(dest_buf))
			dest_buf[:len(read_buf)] = read_buf
			return len(read_buf)

		return readinto_using_read

	raise TypeError('stream must be readable')


class FileMapper:
	__MIN_WINDOW_SIZE: ClassVar[int] = 32 * 1048576
	__MMAP_EXTRA_KWARGS: ClassVar[Dict[str, Any]] = {'trackfd': False} if sys.version_info >= (3, 13) and os.name != 'nt' else {}

	def __init__(self, file_path: Union[str, bytes, Path], lookahead: int):
		self.__file: Optional[io.FileIO] = None
		self.__file = open(file_path, 'rb', buffering=0)
		self.__file_size: int = os.fstat(self.__file.fileno()).st_size
		if self.__file_size == 0:
			self.close()

		granularity = mmap.ALLOCATIONGRANULARITY
		window_size = max(self.__MIN_WINDOW_SIZE, 4 * lookahead, lookahead + granularity)
		self.__granularity = granularity
		self.__window_size = (window_size + granularity - 1) // granularity * granularity

	@property
	def file_size(self) -> int:
		return self.__file_size

	def map_window(self, offset: int) -> Tuple[int, memoryview]:
		if self.__file is None:
			raise ValueError('file mapper is closed')
		if not (0 <= offset < self.__file_size):
			raise ValueError(f'offset {offset} is out of range [0, {self.__file_size})')
		window_start = offset - offset % self.__granularity
		window_len = min(self.__window_size, self.__file_size - window_start)
		mmap_obj = mmap.mmap(self.__file.fileno(), window_len, access=mmap.ACCESS_READ, offset=window_start, **self.__MMAP_EXTRA_KWARGS)
		return window_start, memoryview(mmap_obj)

	def close(self):
		if self.__file is not None:
			self.__file.close()
			self.__file = None

	def __del__(self):
		self.close()


def create_file_mapper(file_path: Union[str, bytes, Path], lookahead: int) -> FileMapper:
	return FileMapper(file_path, lookahead)
