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
    
    print(f"[{prefix}]({file_name}:{line_number} in {func_name}()) {message}", file=sys.stderr)


def configurar_stderr(show_logs):
    """Descarta o stderr (/dev/null), a menos que --show_logs esteja ativa."""

    if show_logs:
        return

    # Descarrega o que já estiver pendente antes de trocar o destino.
    sys.stderr.flush()

    # Aponta o descritor 2 para /dev/null.
    with open(os.devnull, 'w') as destino:
        os.dup2(destino.fileno(), 2)
