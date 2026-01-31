import bcrypt
import hashlib

 

def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def salvar_refresh(cursor, id_usuario, refresh_token, expira_em):
    cursor.execute('''
        INSERT INTO refresh_tokens (id_usuario, hash_token, expira_em)
            VALUES (%s, %s, %s)''',
            (id_usuario, hash_token(refresh_token), expira_em)
    )
    

def refresh_valido(cursor, refresh_token):
    cursor.execute('''
        SELECT id, id_usuario FROM refresh_tokens
            WHERE hash_token = %s
            AND revogado = FALSE
            AND expira_em > NOW()''',
            (hash_token(refresh_token),)
    )
    
    return cursor.fetchone()


def revogar_refresh(cursor, refresh_token):
    cursor.execute('''
        UPDATE refresh_tokens SET
            revogado = TRUE
            WHERE hash_token = %s''',
            (hash_token(refresh_token),)
    )


def revogar_todos_refresh(cursor, id_usuario):
    cursor.execute('''
        UPDATE refresh_tokens SET
            revogado = TRUE
            WHERE id_usuario = %s''',
            (id_usuario,)
    )


def criar_usuario(cursor, usuario, senha):
    senha_hash = bcrypt.hashpw(
        senha.encode(),
        bcrypt.gensalt()
    ).decode()

    cursor.execute('''
        INSERT INTO usuarios (usuario, senha_hash, role)
            VALUES (%s, %s, %s)''',
            (usuario, senha_hash)
    )


def buscar_role_usuario(cursor, id_usuario: str):
    cursor.execute('''
        SELECT role FROM usuarios WHERE id = %s
            AND ativo = TRUE''', (id_usuario,))
    
    usuario = cursor.fetchone()
    return usuario['role'] if usuario else None
