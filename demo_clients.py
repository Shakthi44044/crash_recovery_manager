"""
demo_clients.py

Scripted client interactions for the chat server demo:
- Connect as Alice (T1): post to A, then disconnect without commit
- Connect as Bob   (T2): post to B, then send /commit
- Connect as Carol (T3): post to C, then send /crash to crash the server

This script performs each connection sequentially.
"""
import socket
import time

HOST = '127.0.0.1'
PORT = 9000


def do_session(lines, wait=0.1):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.connect((HOST, PORT))
    f = s.makefile(mode='rw', encoding='utf-8', newline='\n')
    welcome = f.readline()
    print('SERVER:', welcome.strip())
    for L in lines:
        print('CLIENT ->', L)
        f.write(L + '\n')
        f.flush()
        # read one response line if available
        resp = f.readline()
        if resp:
            print('SERVER ->', resp.strip())
        time.sleep(wait)
    f.close()
    s.close()


if __name__ == '__main__':
    # Alice: no commit
    do_session(['A: hi from Alice'])
    time.sleep(0.2)

    # Bob: commit
    do_session(['B: hi from Bob', '/commit'])
    time.sleep(0.2)

    # Carol: crash the server after write
    do_session(['C: hi from Carol', '/crash'])

    print('\nDemo script finished (server should have crashed).')
