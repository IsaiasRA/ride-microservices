from dotenv import load_dotenv
from flask import jsonify, request, g
from datetime import datetime, timedelta, timezone
from app.log import configurar_logging
from typing import Tuple, Dict, Any
from main import conexao
from app.request_tracing import RequestIdAdapter
from app.refresh_tokens import buscar_role_usuario
from functools import wraps
import jwt
import os
import logging


load_dotenv()

configurar_logging()
base_logger = logging.getLogger(__name__)
logger = RequestIdAdapter(base_logger, {})


SECRET_KEY = os.getenv("SECRET_KEY")
ALGORITHM = "HS256"
ACCESS_EXPIRES_MIN = 30
REFRESH_EXPIRES_DAYS = 7


def gerar_tokens(id_usuario: str) -> Tuple[Dict[str, Any], int]:
    agora = datetime.now(timezone.utc)
    try:
        access_payload = {
            'sub': str(id_usuario),
            'type': 'access',
            'iat': int(agora.timestamp()),
            'exp': int((agora + timedelta(minutes=ACCESS_EXPIRES_MIN)).timestamp())
        }

        refresh_payload = {
            'sub': str(id_usuario),
            'type': 'refresh',
            'iat': int(agora.timestamp()),
            'exp': int((agora + timedelta(days=REFRESH_EXPIRES_DAYS)).timestamp())
        }

        if not SECRET_KEY:
            logger.critical('SECRET_KEY não configurada.')
            return {'erro': 'Erro de configuração do servidor!'}, 500

        access_token = jwt.encode(access_payload, SECRET_KEY, algorithm=ALGORITHM)
        refresh_token = jwt.encode(refresh_payload, SECRET_KEY, algorithm=ALGORITHM)

        logger.info('Access e Refresh tokens gerados com sucesso.')
        return {
            'access_token': access_token,
            'refresh_token': refresh_token,
            'refresh_exp': agora + timedelta(days=REFRESH_EXPIRES_DAYS)
        }, 200
    
    except jwt.InvalidKeyError:
        logger.error('Chave SECRET_KEY inválida ao gerar token.')
        return {'erro': 'Chave SECRET_KEY inválida!'}, 500
    
    except jwt.InvalidAlgorithmError:
        logger.error('Algoritmo JWT inválido ao gerar token.')
        return {'erro': 'Algoritmo JWT inválido ao gerar token!'}, 500
    
    except jwt.PyJWTError:
        logger.error('Erro inesperado ao gerar token:', exc_info=True)
        return {'erro': 'Erro inesperado ao gerar token!'}, 500
    

def validar_token(token: str, token_type: str = 'access') -> Tuple[Dict[str, Any], int]:
    try:
        if not SECRET_KEY:
            logger.critical('SECRET_KEY não configurada.')
            return {'erro': 'Erro de configuração do servidor!'}, 500
        
        payload = jwt.decode(token, SECRET_KEY, algorithms=ALGORITHM)

        if not payload.get('sub'):
            logger.warning(
                'Token inválido.')
            return {'erro': 'Token inválido!'}, 401

        if payload.get('type') != token_type:
            logger.warning('Tipo de token inválido.')
            return {'erro': 'Tipo de token inválido!'}, 401

        return payload, 200
    
    except jwt.ExpiredSignatureError:
        logger.warning('Token expirou.')
        return {'erro': 'Token expirou!'}, 401
    
    except jwt.InvalidIssuedAtError:
        logger.warning("Campo 'iat' inválido no token.")
        return {'erro': "Campo 'iat' inválido no token!"}, 401
    
    except jwt.InvalidAlgorithmError:
        logger.warning('Algoritmo JWT inválido no token.')
        return {'erro': 'Algoritmo JWT inválido no token!'}, 401
    
    except jwt.InvalidSignatureError:
        logger.warning(
            'Assinatura inválido no token.')
        return {'erro': 'Assinatura inválida no token!'}, 401
    
    except jwt.DecodeError:
        logger.warning(
            'Token malformado.')
        return {'erro': 'Token malformado!'}, 401
    
    except jwt.InvalidTokenError:
        logger.warning(
            'Token inválido.')
        return {'erro': 'Token inválido!'}, 401
    
    except Exception:
        logger.error('Erro inesperado ao validar token:', exc_info=True)
        return {'erro': 'Erro inesperado ao validar token!'}, 500
    

def rota_protegida(*roles):
    def decorador(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            auth = request.headers.get('Authorization')

            if not auth:
                logger.warning('Token não enviado.')
                return jsonify({'erro': 'Token não enviado!'}), 401
            
            partes = auth.split()

            if len(partes) != 2 or partes[0].lower() != 'bearer':
                logger.warning(
                    'Authorization malformado. Use: Bearer <token>')
                return jsonify(
                    {'erro': 'Authorization malformado! Use: Bearer <token>'}), 401
            
            payload, status = validar_token(partes[1], token_type='access')

            if status != 200:
                return jsonify(payload), status
            
            id_usuario = payload.get('sub')

            with conexao() as cursor:
                role_usuario = buscar_role_usuario(cursor, id_usuario)

            if not role_usuario:
                logger.warning(
                    'Usuário id=%s não encontrado ou inativo.', id_usuario)
                return jsonify({'erro': 'Usuário inválido!'}), 401
            
            if roles and role_usuario not in roles:
                logger.warning(
                    'Acesso negado. role=%s', role_usuario)
                return jsonify({'erro': 'Acesso negado!'}), 403
            
            g.id_usuario = id_usuario
            g.role = role_usuario

            return func(*args, **kwargs)
        return wrapper
    return decorador
