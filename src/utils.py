import inspect
import sys
import os

def log(message, prefix="DEBUG"):
    # Get the frame of the caller (1 step back in the stack)
    caller_frame = inspect.stack()[1]
    
    # Extract file path, line number, and function name
    file_path = caller_frame.filename
    line_number = caller_frame.lineno
    func_name = caller_frame.function
    
    # Get just the file name instead of the absolute path (optional)
    file_name = os.path.basename(file_path)
    
    print(f"[{file_name}:{line_number} in {func_name}()] {prefix}: {message}", file=sys.stderr)
