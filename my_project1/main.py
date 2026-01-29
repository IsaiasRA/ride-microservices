from flask import Flask, jsonify, request, g
from contextlib import closing, contextmanager
from werkzeug.exceptions import (BadRequest,
                                  NotFound,
                                  Conflict)
from app.error import (tratamento_erro_mysql,
                         register_erro_handlers)
from app.log import configurar_logging
from app.validation import validar_json, formatar_nome
from app.auth import (gerar_tokens,
                        rota_protegida,
                          validar_token)
from app.refresh_tokens import (criar_usuario,
                                  refresh_valido,
                                   salvar_refresh,
                                    revogar_refresh,
                                     revogar_todos_refresh)
from app.brute_force import (ip_bloqueado,
                               registrar_falha,
                                 limpar_falhas,
                                  limiter)
from app.gerador_qr_code import gerar_qr_pix
from app.request_tracing import get_request_id
from decimal import Decimal, InvalidOperation
from datetime import datetime, timezone, timedelta
import threading
import logging
import bcrypt
import re
import mysql.connector
import string
import random
import math
import uuid


configurar_logging()
logger = logging.getLogger(__name__)


app1 = Flask('API1')


request_id = get_request_id()


limiter.init_app(app1)


@contextmanager
def criar_banco():
    with closing(mysql.connector.connect(
        host='127.0.0.1',
        user='root',
        password=''
    )) as con:
        try:
            cursor = con.cursor()
            yield cursor
            con.commit()
        except Exception as erro:
            con.rollback()
            tratamento_erro_mysql(erro)
            raise


@contextmanager
def conexao():
    with closing(mysql.connector.connect(
        host='127.0.0.1',
        user='root',
        password='',
        autocommit=False,
        database='meubanco',
        pool_name='mypool',
        pool_size=5
    )) as con:
        try:
            cursor = con.cursor(dictionary=False)
            yield cursor
            con.commit()
        except Exception as erro:
            con.rollback()
            tratamento_erro_mysql(erro)
            raise


with criar_banco() as cursor:
    cursor.execute('''
            CREATE DATABASE IF NOT EXISTS meubanco
                DEFAULT CHARSET utf8mb4
                DEFAULT COLLATE utf8mb4_unicode_ci;''')
    

with conexao() as cursor:
    cursor.execute('''
            CREATE TABLE IF NOT EXISTS usuarios (
                id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
                usuario VARCHAR(100) NOT NULL UNIQUE,
                senha_hash VARCHAR(255) NOT NULL,
                role ENUM('admin', 'passageiro', 'motorista') NOT NULL,
                ativo BOOLEAN DEFAULT TRUE,
                criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
        ''')
    
    cursor.execute("SHOW INDEX FROM usuarios WHERE Key_name = 'idx_usuario_u'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_usuario_u ON usuarios(usuario)')
    
    cursor.execute("SHOW INDEX FROM usuarios WHERE Key_name = 'idx_usuario_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_usuario_data ON usuarios(criado_em DESC)')
    
    
    cursor.execute('''
            CREATE TABLE IF NOT EXISTS refresh_tokens (
                id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
                id_usuario INT UNSIGNED NOT NULL,
                hash_token CHAR(64) NOT NULL,
                expira_em DATETIME NOT NULL,
                revogado BOOLEAN DEFAULT FALSE,
                criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT fk_refresh_usuario
                   FOREIGN KEY (id_usuario)
                   REFERENCES usuarios(id)
                   ON DELETE CASCADE
                   ON UPDATE RESTRICT,
                
                UNIQUE KEY uk_refresh_token (hash_token)
            ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
        ''')
    
    cursor.execute(
        "SHOW INDEX FROM refresh_tokens WHERE Key_name = 'idx_refresh_usuario'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_refresh_usuario ON refresh_tokens(id_usuario)')

    cursor.execute(
        "SHOW INDEX FROM refresh_tokens WHERE Key_name = 'idx_refresh_token'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_refresh_token ON refresh_tokens(hash_token)')

    cursor.execute(
        "SHOW INDEX FROM refresh_tokens WHERE Key_name = 'idx_refresh_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_refresh_data ON refresh_tokens(criado_em DESC)')


    cursor.execute('''
            CREATE TABLE IF NOT EXISTS passageiros (
                id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
                nome VARCHAR(100) NOT NULL CHECK(LENGTH(TRIM(nome)) > 0),
                cpf CHAR(11) NOT NULL CHECK(LENGTH(TRIM(cpf)) = 11),
                telefone VARCHAR(20) NOT NULL CHECK(LENGTH(TRIM(telefone)) >= 8),
                status ENUM('ativo', 'bloqueado') NOT NULL DEFAULT 'ativo',
                criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                atualizado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                   ON UPDATE CURRENT_TIMESTAMP,
                
                UNIQUE KEY uk_passa_cpf (cpf),
                UNIQUE KEY uk_passa_telefone (telefone)
            ) ENGINE = InnoDB DEFAULT CHARSET utf8mb4 COLLATE utf8mb4_unicode_ci;
        ''')
        
    cursor.execute("SHOW INDEX FROM passageiros WHERE Key_name = 'idx_passa_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_passa_data ON passageiros(criado_em DESC)')

    cursor.execute("SHOW INDEX FROM passageiros WHERE Key_name = 'idx_passa_status'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_passa_status ON passageiros(status)')

        
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS pagamentos_pix (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_viagem INT UNSIGNED NOT NULL,
            id_passageiro INT UNSIGNED NOT NULL,
            txid VARCHAR(35) NOT NULL,
            idempotency_key VARCHAR(64) NOT NULL,
            valor DECIMAL(14, 2) NOT NULL CHECK(valor > 0),
            qr_code_payload TEXT NOT NULL,
            status ENUM('pendente', 'confirmado', 'expirado', 'cancelado')
                NOT NULL DEFAULT 'pendente',
            liquidado_em DATETIME NULL,
            expira_em DATETIME NOT NULL,
            expirado_em DATETIME NULL,
            criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
                   

            CONSTRAINT fk_pix_viagem
                FOREIGN KEY (id_viagem)
                REFERENCES viagens(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_pix_passageiro
                FOREIGN KEY (id_passageiro)
                REFERENCES passageiros(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_pix_status_liquidado
                CHECK(
                   (status = 'confirmado' AND liquidado_em IS NOT NULL)
                   OR status <> 'confirmado'),
            
            CONSTRAINT chk_pix_criado_liquidado
                CHECK(liquidado_em IS NULL OR liquidado_em >= criado_em),
            
            UNIQUE KEY uk_pix_txid (txid),
            UNIQUE KEY uk_pix_idempotency_key (idempotency_key)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute("SHOW INDEX FROM pagamentos_pix WHERE Key_name = 'idx_pix_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_pix_data ON pagamentos_pix(criado_em DESC)')
        
    cursor.execute(
        "SHOW INDEX FROM pagamentos_pix WHERE Key_name = 'idx_pix_passa_status_data'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_pix_passa_status_data ON' \
            ' pagamentos_pix(id_passageiro, status, criado_em DESC)')

    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS chave_pix_motorista (
            id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_motorista INT UNSIGNED NOT NULL,
            tipo_chave ENUM('cpf', 'cnpj', 'email', 'telefone', 'aleatoria') NOT NULL,
            chave_pix VARCHAR(140) NOT NULL,
            nome_recebedor VARCHAR(100) NOT NULL,
            status ENUM('ativa', 'removida') NOT NULL DEFAULT 'ativa',
            criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_chave_motorista
                FOREIGN KEY (id_motorista)
                REFERENCES motoristas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            UNIQUE KEY uk_chave_pix_global (tipo_chave, chave_pix),
            UNIQUE KEY uk_motorista_chave_ativa (id_motorista, tipo_chave)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        "SHOW INDEX FROM chave_pix_motorista WHERE Key_name = 'idx_chave_moto'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_chave_moto ON chave_pix_motorista(id_motorista)')

    cursor.execute("SHOW INDEX FROM chave_pix_motorista WHERE Key_name = 'idx_chave_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_chave_data ON chave_pix_motorista(criado_em DESC)')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS pagamentos_debito (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_viagem INT UNSIGNED NOT NULL,
            id_passageiro INT UNSIGNED NOT NULL,
            autorizacao VARCHAR(64) NOT NULL,
            idempotency_key VARCHAR(64) NOT NULL,
            valor DECIMAL(14, 2) NOT NULL CHECK(valor > 0),
            status ENUM('pendente', 'aprovado', 'negado', 'estornado')
                NOT NULL DEFAULT 'pendente',
            liquidado_em DATETIME NULL,
            criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_debito_passageiro
                FOREIGN KEY (id_passageiro)
                REFERENCES passageiros(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_debito_status_liquidado
                CHECK((
                   status = 'aprovado' AND liquidado_em IS NOT NULL)
                   OR status <> 'aprovado'),
            
            UNIQUE KEY uk_debito_autorizacao (autorizacao),
            UNIQUE KEY uk_debito_idempotency_key (idempotency_key)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        "SHOW INDEX FROM pagamentos_debito WHERE Key_name = 'idx_debito_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_debito_data ON pagamentos_debito(criado_em DESC)')
    
    cursor.execute(
        "SHOW INDEX FROM pagamentos_debito WHERE Key_name = 'idx_debito_passa_status_data'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_debito_passa_status_data' \
            ' ON pagamentos_debito(id_passageiro, status, criado_em DESC)')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS credito_passageiro (
            id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_passageiro INT UNSIGNED NOT NULL,
            idempotency_key VARCHAR(64) NOT NULL,
            limite_total DECIMAL(14, 2) NOT NULL
                    CHECK(limite_total > 0),
            limite_utilizado DECIMAL(14, 2) NOT NULL
                    DEFAULT 0.00 CHECK(limite_utilizado >= 0),
            status ENUM('ativo', 'bloqueado') NOT NULL DEFAULT 'ativo',
                   
            CONSTRAINT fk_credito_passageiro
                FOREIGN KEY (id_passageiro)
                REFERENCES passageiros(id)
                ON DELETE RESTRICT UPDATE CASCADE,
                
            CONSTRAINT chk_credito_utilizado_total
                CHECK(limite_utilizado <= limite_total),
            
            UNIQUE KEY uk_credito_idempotency_key (idempotency_key),
            UNIQUE KEY uk_credito_passageiro (id_passageiro)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS parcelas_credito (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_viagem INT UNSIGNED NOT NULL,
            numero_parcela TINYINT UNSIGNED NOT NULL,
            total_parcelas TINYINT UNSIGNED NOT NULL,
                    CHECK(total_parcelas BETWEEN 1 AND 12),
            valor_parcelado DECIMAL(14, 2) NOT NULL CHECK(valor_parcelado > 0),
            status ENUM('pendente', 'paga', 'cancelada')
                NOT NULL DEFAULT 'pendente',
            pago_em DATETIME NULL,
            
            CONSTRAINT fk_parcela_viagem
                FOREIGN KEY (id_viagem)
                REFERENCES viagens(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_parcela_status_paga
                CHECK(
                   (status = 'paga' AND pago_em IS NOT NULL)
                   OR status <> 'paga'),
                
            UNIQUE KEY uk_parcela_viagem_numero (id_viagem, numero_parcela)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        "SHOW INDEX FROM parcelas_credito WHERE Key_name = 'idx_parcela_viagem_status'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_parcela_viagem_status ON parcelas_credito(id_viagem, status)')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS faturas_credito (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_passageiro INT UNSIGNED NOT NULL,
            id_credito_passageiro INT UNSIGNED NOT NULL,
            id_parcela INT UNSIGNED NOT NULL,
            vencimento DATE NOT NULL,
            vencido_em DATE NULL,
            valor_fatura DECIMAL(14, 2) NOT NULL CHECK(valor_fatura > 0),
            status ENUM('aberta', 'paga', 'fechada', 'atrasada', 'cancelada')
                    NOT NULL DEFAULT 'aberta',
            pago_em DATETIME NULL,
            criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_fatura_passageiro
                FOREIGN KEY (id_passageiro)
                REFERENCES passageiros(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_fatura_credito_passageiro
                FOREIGN KEY (id_credito_passageiro)
                REFERENCES credito_passageiro(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_fatura_parcela
                FOREIGN KEY (id_parcela)
                REFERENCES parcelas_credito(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT chk_fatura_status_paga
                CHECK(
                   (status = 'paga' AND pago_em IS NOT NULL)
                   OR status <> 'paga'),

            UNIQUE KEY uk_fatura_parcela (id_parcela)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute("SHOW INDEX FROM faturas_credito WHERE Key_name = 'idx_fatura_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_fatura_data ON faturas_credito(criado_em DESC)')

    cursor.execute(
        "SHOW INDEX FROM faturas_credito WHERE Key_name = 'idx_fatura_passa_status_data'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_fatura_passa_status_data' \
            ' ON faturas_credito(id_passageiro, status, criado_em DESC)')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS pagamentos_boleto (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_viagem INT UNSIGNED NOT NULL,
            id_passageiro INT UNSIGNED NOT NULL,
            codigo_barras VARCHAR(100) NOT NULL,
            idempotency_key VARCHAR(64) NOT NULL,
            valor DECIMAL(14, 2) NOT NULL CHECK(valor > 0),
            vencimento DATE NOT NULL,
            vencido_em DATE NULL,
            status ENUM(
                   'emitido',
                   'pago',
                   'vencido',
                   'cancelado'
                   ) NOT NULL,
            pago_em DATETIME NULL,
            criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_boleto_passageiro
                FOREIGN KEY (id_passageiro)
                REFERENCES passageiros(id)
                ON DELETE RESTRICT UPDATE CASCADE,
                
            CONSTRAINT fk_boleto_viagem
                FOREIGN KEY (id_viagem)
                REFERENCES viagens(id)
                ON DELETE RESTRICT UPDATE CASCADE,
            
            CONSTRAINT chk_boleto_status_pago
                CHECK(
                   (status = 'pago' AND pago_em IS NOT NULL)
                   OR status <> 'pago'),
            
            CONSTRAINT chk_pago_data
                CHECK(
                   (pago_em IS NULL OR pago_em >= criado_em)
                   ),
            
            UNIQUE KEY uk_boleto_codigo (codigo_barras),
            UNIQUE KEY uk_boleto_idempotency_key (idempotency_key)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
        
    cursor.execute(
        "SHOW INDEX FROM pagamentos_boleto WHERE Key_name = 'idx_boleto_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_boleto_data ON pagamentos_boleto(criado_em DESC)')
        
    cursor.execute(
        "SHOW INDEX FROM pagamentos_boleto WHERE Key_name = 'idx_boleto_passa_status_data'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_boleto_passa_status_data' \
            ' ON pagamentos_boleto(id_passageiro, status, criado_em DESC)')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS movimentacoes_financeiras (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_pagamento_pix BIGINT UNSIGNED NOT NULL,
            id_motorista INT UNSIGNED NOT NULL,
            tipo ENUM(
                   'credito',
                   'debito',
                   'estorno',
                   'ajuste'
                   ) NOT NULL,
            origem ENUM(
                   'pix',
                   'credito',
                   'debito',
                   'boleto',
                   'manual',
                   'sistema'
                   ) NOT NULL,
            status ENUM('pendente', 'confirmada', 'expirada', 'cancelada')
                   NOT NULL DEFAULT 'pendente',
            valor DECIMAL(14, 2) NOT NULL CHECK(valor > 0),
            impacto_saldo ENUM('disponivel', 'bloqueado') NOT NULL,
            descricao VARCHAR(255) NOT NULL,
            tipo_referencia VARCHAR(100) NULL,
            liquidado_em DATETIME NULL,
            data_vencimento DATE NULL,
            criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_chave_pagamento_pix
                FOREIGN KEY (id_pagamento_pix)
                REFERENCES pagamentos_pix(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_mov_status_liquidacao
                CHECK((status = 'confirmada' AND liquidado_em IS NOT NULL)
                OR status <> 'confirmada'),
            
            CONSTRAINT chk_mov_impacto
                CHECK(
                   (status = 'pendente' AND impacto_saldo = 'bloqueado')
                   OR status <> 'pendente')
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        "SHOW INDEX FROM movimentacoes_financeiras WHERE Key_name = 'idx_mov_data'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_mov_data ON movimentacoes_financeiras(criado_em DESC)')
        
    cursor.execute(
        "SHOW INDEX FROM movimentacoes_financeiras" \
        " WHERE Key_name = 'idx_mov_pix_vencimento_status'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_mov_pix_vencimento_status' \
            ' ON movimentacoes_financeiras(id_pagamento_pix, status, data_vencimento)')
        

    cursor.execute('''
            CREATE TABLE IF NOT EXISTS motoristas (
                id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
                nome VARCHAR(100) NOT NULL CHECK(LENGTH(TRIM(nome)) > 0),
                cnh CHAR(11) NOT NULL CHECK(LENGTH(TRIM(cnh)) = 11),
                telefone VARCHAR(20) NOT NULL UNIQUE CHECK(LENGTH(TRIM(telefone)) >= 8),
                categoria_cnh ENUM('A', 'B', 'C', 'D', 'E') NOT NULL,
                placa CHAR(7) NOT NULL CHECK(LENGTH(TRIM(placa)) = 7),
                modelo_carro VARCHAR(50) NOT NULL,
                ano_carro INT UNSIGNED NOT NULL CHECK(ano_carro >= 1980),
                status ENUM('ativo', 'bloqueado')NOT NULL DEFAULT 'ativo',
                criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                atualizado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    ON UPDATE CURRENT_TIMESTAMP,

                UNIQUE KEY uk_moto_cnh (cnh),
                UNIQUE KEY uk_moto_telefone (telefone),
                UNIQUE KEY uk_moto_placa (placa)
            ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
        ''')

    cursor.execute(
        "SHOW INDEX FROM motoristas WHERE Key_name = 'idx_moto_data'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_moto_data ON motoristas(criado_em DESC)')
        
    cursor.execute("SHOW INDEX FROM motoristas WHERE Key_name = 'idx_moto_status'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_moto_status ON motoristas(status)')


    cursor.execute('''
            CREATE TABLE IF NOT EXISTS viagens (
                id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
                id_passageiro INT UNSIGNED NOT NULL,
                id_motorista INT UNSIGNED NOT NULL,
                km DECIMAL(8, 2) NOT NULL CHECK(km > 0),
                valor_por_km DECIMAL(10, 2) NOT NULL CHECK(valor_por_km > 0),
                total DECIMAL(10, 2) NOT NULL CHECK(total > 0),
                status ENUM('criada', 'em_andamento', 'aguardando_pagamento',
                   'finalizada', 'cancelada') NOT NULL DEFAULT 'criada',
                criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                status_atualizado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    ON UPDATE CURRENT_TIMESTAMP,
                   
                CONSTRAINT fk_viagens_passageiro
                   FOREIGN KEY (id_passageiro)
                   REFERENCES passageiros(id)
                   ON DELETE RESTRICT ON UPDATE RESTRICT,

                CONSTRAINT fk_viagens_motoristas
                    FOREIGN KEY (id_motorista)
                    REFERENCES motoristas(id)
                    ON DELETE RESTRICT ON UPDATE RESTRICT
            ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE utf8mb4_unicode_ci;
        ''')
    
    cursor.execute("SHOW INDEX FROM viagens WHERE Key_name = 'idx_viagens_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_viagens_data ON viagens(criado_em DESC)')
    
    cursor.execute(
        "SHOW INDEX FROM viagens WHERE Key_name = 'idx_viagens_passa_status'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_viagens_passa_status ON' \
            ' viagens(id_passageiro, status)')

    cursor.execute(
        "SHOW INDEX FROM viagens WHERE Key_name = 'idx_viagens_moto_status'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_viagens_moto_status ON viagens(id_motorista, status)')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS viagens_enderecos (
            id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_viagem INT UNSIGNED NOT NULL,
            tipo ENUM('origem', 'destino') NOT NULL,
            rua VARCHAR(150) NOT NULL,
            numero VARCHAR(20) NOT NULL,
            bairro VARCHAR(100) NOT NULL,
            cidade VARCHAR(100) NOT NULL,
            estado CHAR(2) NOT NULL CHECK(LENGTH(TRIM(estado)) = 2),
            criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            endereco_atualizado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_endereco_viagem
                FOREIGN KEY (id_viagem)
                REFERENCES viagens(id)
                ON DELETE RESTRICT ON UPDATE RESTRICT,
            
            UNIQUE KEY uk_viagem_tipo (id_viagem, tipo)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;''')
    

    cursor.execute(
        "SHOW INDEX FROM viagens_enderecos WHERE Key_name = 'idx_endereco_viagem'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_endereco_viagem ON viagens_enderecos(id_viagem)')


@app1.route('/admin/passageiros', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def listar_passageiros_admin():
    request_id = get_request_id()
    try:
        logger.info(
            '[request_id=%s] Listando passageiros...', 
            request_id)

        try:
            page = int(request.args.get('page', 1))
            limit = int(request.args.get('limit', 20))
        except ValueError as erro:
            logger.warning(
                '[request_id=%s] Parâmetros de páginação inválidos: %s', 
                request_id, erro)
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400
        
        if page < 1 or limit < 1 or limit > 50:
            logger.warning(
                '[request_id=%s] Parâmetros '\
                'inválidos: page=%s, limit=%s.', 
                request_id, page, limit)
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400

        offset = (page - 1) * limit

        with conexao() as cursor:
            cursor.execute('SELECT COUNT(*) FROM passageiros')
            total = cursor.fetchone()[0]

            cursor.execute('''
                SELECT id, nome, telefone, status,
                       criado_em, atualizado_em
                    FROM passageiros ORDER BY criado_em DESC
                    LIMIT %s OFFSET %s''', (limit, offset))

            dados = [{
                'id': p[0],
                'nome': p[1],
                'telefone': p[2],
                'status': p[3],
                'criado_em': p[4],
                'atualizado_em': p[5]
            } for p in cursor.fetchall()]
            
            total_pages = math.ceil(total / limit) if limit else 0

            logger.info(
                '[request_id=%s] Listagem de passageiros bem-sucedida.', 
                request_id)
            return jsonify({
                'data': dados,
                'pagination': {
                    'page': page,
                    'limit': limit,
                    'total': total,
                    'total_pages': total_pages,
                    'has_next': page < total_pages,
                    'has_prev': page > 1
                }
            }), 200
        
    except Exception:
        logger.error(
            '[request_id=%s] Erro inesperado '\
            'ao listar passageiros.', request_id, exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao listar passageiros!'}), 500


@app1.route('/admin/passageiros/<int:id_passageiro>', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def buscar_passageiro_admin(id_passageiro):
    request_id = get_request_id()
    try:
        logger.info(
            '[request_id=%s] Buscando passageiro id=%s...', 
            request_id, id_passageiro)

        with conexao() as cursor:
            cursor.execute('''
                SELECT id, nome, telefone, status,
                       criado_em, atualizado_em
                    FROM passageiros WHERE id = %s''', (id_passageiro,))
            dado = cursor.fetchone()

            if not dado:
                logger.warning(
                    '[request_id=%s] Passageiro id=%s não encontrado.', 
                    request_id, id_passageiro)
                return jsonify({'erro': 'Passageiro não encontrado!'}), 404

            logger.info(
                '[request_id=%s] Busca de passageiro id=%s bem-sucedida.', 
                request_id, id_passageiro)
            return jsonify({
                'id': dado[0],
                'nome': dado[1],
                'telefone': dado[2],
                'status': dado[3],
                'criado_em': dado[4],
                'atualizado_em': dado[5]
            }), 200
        
    except Exception:
        logger.error(
            '[request_id=%s] Erro inesperado '\
            'ao buscar passageiros.', request_id, exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao buscar passageiros!'}), 500


@app1.route('/register', methods=['POST'])
@limiter.limit('3 per minute')
def register():
    request_id = get_request_id()
    try:
        logger.info(
            '[request_id=%s] Registrando usuário...', 
            request_id)

        dados = validar_json()

        NORMALIZACOES = {
            'usuario': lambda v: str(v).strip(),
            'senha': lambda v: str(v).strip(),
            'role': lambda v: str(v).strip().lower()
        }

        REGRAS = {
            'usuario': lambda v: v != '',
            'senha': lambda v: v != '',
            'role': lambda v: v in ('admin', 'passageiro', 'motorista')
        }

        faltando = [c for c in REGRAS if c not in dados]

        if faltando:
            logger.warning(
                "[request_id=%s] Campos obrigatórios: %s", 
                request_id, ', '.join(faltando))
            return jsonify({'erro': f"Campos obrigatórios: {', '.join(faltando)}"}), 400
        
        for campo, regra in REGRAS.items():
            try:
                valor = dados[campo]
                valor = NORMALIZACOES[campo](valor)

                if not regra(valor):
                    raise ValueError
                
                dados[campo] = valor

            except Exception:
                logger.warning(
                    '[request_id=%s] Valor inválido para %s: %s', 
                    request_id, campo, dados.get(campo))
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400
            
        with conexao() as cursor:
            cursor.execute('SELECT id FROM usuarios WHERE usuario = %s',
                           (dados['usuario'],))
            
            if cursor.fetchone():
                logger.warning(
                    '[request_id=%s] Usuário existente.', 
                    request_id)
                return jsonify({'erro': 'Usuário já existe!'}), 409
            
            criar_usuario(
                cursor,
                dados['usuario'],
                dados['senha'],
                dados['role']
            )
            
            logger.info(
                '[request_id=%s] Usuário criado.', 
                request_id)
            return jsonify({'mensagem': 'Usuário criado com sucesso.'}), 201
        
    except Exception:
        logger.error(
            '[request_id=%s] Erro inesperado '\
            'ao registrar usuário.', request_id, exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao registrar usuário!'}), 500


@app1.route('/login', methods=['POST'])
@limiter.limit('5 per minute')
def login():
    request_id = get_request_id()
    try:
        logger.info(
            '[request_id=%s] Gerando tokens...', 
            request_id)

        ip = request.headers.get('X-Forwarded-For', request.remote_addr)

        if ip_bloqueado(ip):
            logger.warning(
                '[request_id=%s] IP bloqueado por brute force.', 
                request_id)
            return jsonify(
                {'erro': 'Muitas tentativas de login. Tente novamente mais tarde'
            }), 429

        dados = validar_json()

        REGRAS = {
            'usuario': lambda v: v != '',
            'senha': lambda v: v != ''
        }

        faltando = [c for c in REGRAS if c not in dados]

        if faltando:
            logger.warning(
                "[request_id=%s] Campos obrigatórios: %s", 
                request_id, ', '.join(faltando))
            return jsonify({'erro': f"Campos obrigatórios: {', '.join(faltando)}"}), 400

        for campo, regra in REGRAS.items():
            try:
                valor = str(dados[campo]).strip()

                if not regra(valor):
                    raise ValueError

                dados[campo] = valor

            except Exception:
                logger.warning(
                    '[request_id=%s] Valor inválido para %s: %s', 
                    request_id, campo, dados.get(campo))
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400

        with conexao() as cursor:
            cursor.execute('''
                SELECT id, senha_hash FROM usuarios
                    WHERE usuario = %s''',
                    (dados['usuario'],))
            
            usuario = cursor.fetchone()

            if not usuario:
                logger.warning(
                    '[request_id=%s] Falha de autenticação no login.', 
                    request_id)
                registrar_falha(ip)
                return jsonify({'erro': 'Falha de autenticação no login!'}), 401
            
            id_usuario_db, senha_hash = usuario

            if not bcrypt.checkpw(
                dados['senha'].encode(),
                senha_hash.encode()
            ):
                logger.warning(
                    '[request_id=%s] Falha de autenticação no login.', 
                    request_id)
                registrar_falha(ip)
                return jsonify({'erro':'Falha de autenticação no login!'}), 401
            
            limpar_falhas(ip)

            tokens, status = gerar_tokens(id_usuario_db)
            if status != 200:
                return jsonify(tokens), status

            salvar_refresh(
                cursor,
                id_usuario_db,
                tokens['refresh_token'],
                tokens['refresh_exp']
            )

            response = jsonify({
                'access_token': tokens['access_token']
            })

            response.set_cookie(
                'refresh_token',
                tokens['refresh_token'],
                httponly=True,
                secure=True,
                samesite='Lax',
                max_age=60 * 60 * 24 * 7
            )

            return response, 200

    except Exception:
        logger.error(
            '[request_id=%s] Erro inesperado '\
            'ao gerar token.', request_id, exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao gerar token!'}), 500


@app1.route('/refresh', methods=['POST'])
@limiter.limit('10 per minute')
def refresh():
    request_id = get_request_id()
    try:
        logger.info(
            '[request_id=%s] Gerando refresh token...', 
            request_id)

        refresh_token = request.cookies.get('refresh_token')

        if not refresh_token:
            logger.warning(
                '[request_id=%s] Refresh token não enviado.', 
                request_id)
            return jsonify({'erro': 'Refresh token não enviado!'}), 401

        payload, status = validar_token(refresh_token, token_type='refresh')
        if status != 200:
            response = jsonify(payload)
            response.set_cookie(
                'refresh_token',
                '',
                expires=0,
                httponly=True,
                secure=True,
                samesite='Lax'
            )
            return response, status
        

        with conexao() as cursor:
            registro = refresh_valido(cursor, refresh_token)

            if not registro:
                logger.warning(
                    '[request_id=%s] Refresh token revogado ou inexistente.', 
                    request_id)
                response = jsonify({'erro': 'Refresh token inválido ao revogar!'})

                response.set_cookie(
                    'refresh_token',
                    '',
                    expires=0,
                    httponly=True,
                    secure=True,
                    samesite='Lax'
                )

                return response, 401
            
            revogar_refresh(cursor, refresh_token)

            novos_tokens, _ = gerar_tokens(payload['sub'])

            salvar_refresh(
                cursor,
                payload['sub'],
                novos_tokens['refresh_token'],
                novos_tokens['refresh_exp']
            )

            response = jsonify({
                'access_token': novos_tokens['access_token']
            })

            response.set_cookie(
                'refresh_token',
                novos_tokens['refresh_token'],
                httponly=True,
                secure=True,
                samesite='Lax',
                max_age=60 * 60 * 24 * 7
            )

            return response, 200

    except Exception:
        logger.error(
            '[request_id=%s] Erro inesperado '\
            'ao renovar token.', request_id, exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao renovar token!'}), 500


@app1.route('/logout', methods=['POST'])
@limiter.limit('10 per minute')
def logout():
    request_id = get_request_id()
    try:
        logger.info(
            '[request_id=%s] Revogando refresh tokens...', 
            request_id)

        refresh_token = request.cookies.get('refresh_token')
        
        if not refresh_token:
            logger.warning(
                '[request_id=%s] Refresh token não enviado.', 
                request_id)
            return jsonify({'erro':'Refresh token não enviado!'}), 401

        payload, status =  validar_token(refresh_token, token_type='refresh')

        if status == 200:
            with conexao() as cursor:
                revogar_todos_refresh(cursor, payload['sub'])
            
        response = jsonify({'mensagem': 'Logout realizado com sucesso!'})

        response.set_cookie(
            'refresh_token',
            '',
            expires=0,
            httponly=True,
            secure=True,
            samesite='Lax'
        )

        return response, 200
    
    except Exception:
        logger.error(
            '[request_id=%s] Erro inesperado no logout.', 
            request_id, exc_info=True)
        return jsonify({'erro': 'Erro inesperado no logout!'}), 500


@app1.route('/admin/passageiros', methods=['POST'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def adicionar_passageiro_admin():
    request_id = get_request_id()
    try:
        logger.info(
            '[request_id=%s] Adicionando passageiro...', 
            request_id)

        dados = validar_json()

        NORMALIZACOES = {
            'nome': lambda v: formatar_nome(v),
            'cpf': lambda v: str(v).strip(),
            'telefone': lambda v: str(v).strip()
        }

        REGRAS = {
            'nome': lambda v: v != '',
            'cpf': lambda v: re.fullmatch(r'\d{11}', v) is not None,
            'telefone': lambda v: re.fullmatch(r'\d{10,11}', v) is not None
        }

        faltando = [c for c in REGRAS if c not in dados or dados[c] is None]

        if faltando:
            logger.warning(
                "[request_id=%s] Campos obrigatórios: %s", 
                request_id, ', '.join(faltando))
            return jsonify({'erro': f"Campos obrigatórios: {', '.join(faltando)}"}), 400

        for campo, regra in REGRAS.items():
            try:
                valor = dados[campo]
                valor = NORMALIZACOES[campo](valor)

                if not regra(valor):
                    raise ValueError

                dados[campo] = valor

            except Exception:
                logger.warning(
                    '[request_id=%s] Valor inválido para %s: %s', 
                    request_id, campo, dados.get(campo))
                return jsonify({'erro': f'Valor inválido para {campo}'}), 400

        with conexao() as cursor:
            cursor.execute('''
                INSERT INTO passageiros (
                    nome, cpf, telefone, status)
                    VALUES (%s, %s, %s, 'ativo')
                ''', (dados['nome'], dados['cpf'],
                     dados['telefone'])
                )
            
            novo_id = cursor.lastrowid
            logger.info(
                '[request_id=%s] Passageiro id=%s adicionado com sucesso.', 
                request_id, novo_id)
            return jsonify({'mensagem': 'Passageiro adicionado com sucesso!',
                            'id': novo_id}), 201

    except Exception:
        logger.error(
            '[request_id=%s] Erro inesperado ao adicionar passageiro.', 
            request_id, exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao adicionar passageiro!'}), 500


@app1.route('/admin/passageiros/<int:id_passageiro>', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def atualizar_passageiro_admin(id_passageiro):
    request_id = get_request_id()
    try:
        logger.info(
            '[request_id=%s] Atualizando passageiro id=%s...', 
            request_id, id_passageiro)

        dados = validar_json()

        NORMALIZACOES = {
            'nome': lambda v: formatar_nome(v),
            'telefone': lambda v: str(v).strip()
        }

        REGRAS = {
            'nome': lambda v: v != '',
            'telefone': lambda v: re.fullmatch(r'\d{10,11}', v) is not None
        }

        enviados = {k: v for k, v in dados.items() if k in REGRAS and v is not None}

        if not enviados:
            logger.warning(
                '[request_id=%s] Nenhum campo enviado para a atualização.', 
                request_id)
            return jsonify({'erro': 'Envie ao menos um campo para atualizar!'}), 400

        for campo, valor in enviados.items():
            try:
                valor = NORMALIZACOES[campo](valor)

                if not REGRAS[campo](valor):
                    raise ValueError

                enviados[campo] = valor

            except Exception:
                logger.warning(
                    '[request_id=%s] Valor inválido para %s: %s', 
                    request_id, campo, dados.get(campo))
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400

        set_sql = ", ".join(f"{campo} = %s" for campo in enviados.keys())
        valores = list(enviados.values()) + [id_passageiro]

        query = f"UPDATE passageiros SET {set_sql} WHERE id = %s AND status = 'ativo'"
        with conexao() as cursor:
            cursor.execute(query, valores)

            if cursor.rowcount == 0:
                cursor.execute(
                    'SELECT id FROM passageiros WHERE id = %s',
                    (id_passageiro,))
                
                if not cursor.fetchone():
                    logger.warning(
                        '[request_id=%s] Passageiro id=%s não encontrado.', 
                        request_id, id_passageiro)
                    return jsonify({'erro': 'Passageiro não encontrado!'}), 404
                
                logger.warning(
                    '[request_id=%s] Passageiro id=%s bloqueado.', 
                    request_id, id_passageiro)
                return jsonify(
                    {'erro': 'Passageiro bloqueado não pode ser atualizado!'}), 409

            logger.info(
                '[request_id=%s] Passageiro id=%s atualizado com sucesso.', 
                request_id, id_passageiro)
            return '', 204

    except Exception:
        logger.error(
            '[request_id=%s] Erro inesperado '\
            'ao atualizar passageiro:', request_id,  exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao atualizar passageiro!'}), 500


@app1.route('/admin/passageiros/<int:id_passageiro>/bloquear', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def bloquear_passageiro_admin(id_passageiro):
    request_id = get_request_id()
    try:
        logger.info(
            '[request_id=%s] Bloqueando passageiro id=%s...', 
            request_id, id_passageiro)
        with conexao() as cursor:
            cursor.execute(
                'SELECT status FROM passageiros WHERE id = %s', (id_passageiro,))
            
            passageiro = cursor.fetchone()

            if not passageiro:
                logger.warning(
                    '[request_id=%s] Passageiro id=%s não encontrado.', 
                    request_id, id_passageiro)
                return jsonify({'erro': 'Passageiro não encontrado!'}), 404
            
            if passageiro[0] == 'bloqueado':
                logger.warning(
                    '[request_id=%s] Passageiro id=%s já foi bloqueado.', 
                    request_id, id_passageiro)
                return jsonify({'erro': 'Passageiro já foi bloqueado!'}), 409
            
            cursor.execute(
                "UPDATE passageiros SET status = 'bloqueado' WHERE id = %s",
                (id_passageiro,))
            logger.info(
                '[request_id=%s] Passageiro id=%s bloqueado com sucesso.', 
                request_id, id_passageiro)
            return '', 204
        
    except Exception:
        logger.error(
            '[request_id=%s] Erro inesperado '\
            'ao bloquear passageiro:', request_id, exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao bloquear passageiro!'}), 500


@app1.route('/admin/passageiros/<int:id_passageiro>/reativar', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def reativar_passageiro_admin(id_passageiro):
    request_id = get_request_id()
    try:
        logger.info(
            '[request_id=%s] Reativando passageiro com id=%s...', 
            request_id, id_passageiro)
        with conexao() as cursor:
            cursor.execute(
                'SELECT status FROM passageiros WHERE id = %s', (id_passageiro,))
            
            passageiro = cursor.fetchone()

            if not passageiro:
                logger.warning(
                    '[request_id=%s] Passageiro id=%s não encontrado.', 
                    request_id, id_passageiro)
                return jsonify({'erro': 'Passsageiro não encontrado!'}), 404
            
            if passageiro[0] == 'ativo':
                logger.warning(
                    '[request_id=%s] Passageiro id=%s já foi ativado.', 
                    request_id, id_passageiro)
                return jsonify({'erro': 'Passageiro já foi ativado!'}), 409
            
            cursor.execute(
                "UPDATE passageiros SET status = 'ativo' WHERE id = %s",
                (id_passageiro,))
            
            logger.info(
                '[request_id=%s] Passageiro id=%s reativado com sucesso.', 
                request_id, id_passageiro)
            return '', 204

    except Exception:
        logger.error(
            '[request_id=%s] Erro inesperado '\
            'ao reativar passageiro:', request_id, exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao reativar passageiro!'}), 500


register_erro_handlers(app1)


app2 = Flask('API2')


@app2.route('/admin/motoristas', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('motorista', 'admin')
def listar_motoristas_admin():
    try:
        logger.info(f'[request_id={g.request_id}] Listando motoristas...')

        try:
            page = int(request.args.get('page', 1))
            limit = int(request.args.get('limit', 20))
        except ValueError as erro:
            logger.warning(
                f'[request_id={g.request_id}] Parâmetros '\
                f'de páginação inválidos: {str(erro)}')
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400
        
        if page < 1 or limit < 1 or limit > 50:
            logger.warning(
                f'[request_id={g.request_id}] Parâmetros '\
                f'inválidos: page={page}, limit={limit}')
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400
        
        offset = (page - 1) * limit

        with conexao() as cursor:
            cursor.execute('SELECT COUNT(*) FROM motoristas')
            total = cursor.fetchone()[0]

            cursor.execute('''
                SELECT id, nome, telefone, categoria_cnh,
                       placa, modelo_carro, ano_carro, status,
                       criado_em, atualizado_em
                    FROM motoristas ORDER BY criado_em DESC
                    LIMIT %s OFFSET %s''', (limit, offset))
            
            dados = [{
                'id': m[0],
                'nome': m[1],
                'telefone': m[2],
                'categoria_cnh': m[3],
                'placa': m[4],
                'modelo_carro': m[5],
                'ano_carro': m[6],
                'status': m[7],
                'criado_em': m[8],
                'atualizado_em': m[9]
            } for m in cursor.fetchall()]

            total_pages = math.ceil(total / limit) if limit else 0

            logger.info(
                f'[request_id={g.request_id}] Listagem '\
                 'de motoristas bem-sucedida.')
            return jsonify({
                'data': dados,
                'pagination': {
                    'page': page,
                    'limit': limit,
                    'total': total,
                    'total_pages': total_pages,
                    'has_next': page < total_pages,
                    'has_prev': page > 1
                }
            }), 200

    except Exception as erro:
        logger.error(
            f'[request_id={g.request_id}] Erro inesperado '\
            f'ao listar motoristas:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao listar motoristas!'}), 500


@app2.route('/admin/motoristas/<int:id_motorista>', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('motorista', 'admin')
def buscar_motorista_admin(id_motorista):
    try:
        logger.info(f'[request_id={g.request_id}] Buscando '\
                    f'motorista id={id_motorista}...')
        
        with conexao() as cursor:
            cursor.execute('''
                SELECT id, nome, telefone, categoria_cnh,
                       placa, modelo_carro, ano_carro, status,
                       criado_em, atualizado_em
                    FROM motoristas WHERE id = %s''',
                    (id_motorista,))
            dado = cursor.fetchone()

            if not dado:
                logger.warning(f'[request_id={g.request_id}] Motorista '\
                               f'{id_motorista} não encontrado.')
                return jsonify({'erro': 'Motorista não encontrado!'}), 404

            logger.info(f'[request_id={g.request_id}] Busca de '\
                        f'motorista id={id_motorista} bem-sucedida.')
            return jsonify({
                'id': dado[0],
                'nome': dado[1],
                'telefone': dado[2],
                'categoria_cnh': dado[3],
                'placa': dado[4],
                'modelo_carro': dado[5],
                'ano_carro': dado[6],
                'status': dado[7],
                'criado_em': dado[8],
                'atualizado_em': dado[9]
            }), 200

    except Exception:
        logger.error(f'[request_id={g.request_id}] Erro inesperado '\
                    f'ao buscar motorista:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao buscar motorista!'}), 500


@app2.route('/admin/motoristas', methods=['POST'])
@limiter.limit('100 per hour')
@rota_protegida('motorista', 'admin')
def adicionar_motorista_admin():
    try:
        logger.info(f'[request_id={g.request_id}] Adicionando motorista...')

        dados = validar_json()

        NORMALIZACOES = {
            'nome': lambda v: formatar_nome(v),
            'cnh': lambda v: str(v).strip(),
            'telefone': lambda v: str(v).strip(),
            'categoria_cnh': lambda v: str(v).strip().upper(),
            'placa': lambda v: str(v).strip().upper(),
            'modelo_carro': lambda v: str(v).strip(),
            'ano_carro': lambda v: int(v)
        }

        REGRAS = {
            'nome': lambda v: v != '',
            'cnh': lambda v: re.fullmatch(r'\d{11}', v) is not None,
            'telefone': lambda v: re.fullmatch(r'\d{10,11}', v) is not None,
            'categoria_cnh': lambda v: v in ('A', 'B', 'C', 'D', 'E'),
            'placa': lambda v: re.fullmatch(
                r'[A-Z]{3}-?\d{4}|[A-Z]{3}\d[A-Z]\d{2}', v) is not None,
            'modelo_carro': lambda v: v != '',
            'ano_carro': lambda v: v >= 1980
        }

        faltando = [c for c in REGRAS if c not in dados or dados[c] is None]

        if faltando:
            logger.warning(f"[request_id={g.request_id}] "\
                           f"Campos obrigatórios: {', '.join(faltando)}")
            return jsonify({'erro': f"Campos obrigatórios: {', '.join(faltando)}"}), 400

        for campo, regra in REGRAS.items():
            try:
                valor = dados[campo]
                valor = NORMALIZACOES[campo](valor)

                if not regra(valor):
                    raise ValueError

                dados[campo] = valor

            except Exception:
                logger.warning(
                    f'[request_id={g.request_id}] Valor inválido '\
                    f'para {campo}: {dados.get(campo)}')
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400

        with conexao() as cursor:
            cursor.execute('''
                INSERT INTO motoristas
                    (nome, cnh, telefone, categoria_cnh,
                     placa, modelo_carro, ano_carro, status)
                     VALUES (%s, %s, %s, %s, %s, %s, %s, 'ativo')''',
                           (dados['nome'], dados['cnh'], dados['telefone'],
                            dados['categoria_cnh'], dados['placa'],
                            dados['modelo_carro'], dados['ano_carro']))

            novo_id = cursor.lastrowid
            logger.info(
                f'[request_id={g.request_id}] Motorista '\
                f'id={novo_id} adicionado com sucesso.')
            return jsonify({'mensagem': 'Motorista adicionado!',
                            'id': novo_id}), 201

    except Exception:
        logger.error(
            f'[request_id={g.request_id}] Erro inesperado '\
            f'ao adicionar motorista:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao adicionar motorista!'}), 500


@app2.route('/admin/motoristas/<int:id_motorista>', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('motorista', 'admin')
def atualizar_motorista_admin(id_motorista):
    try:
        logger.info(
            f'[request_id={g.request_id}] Atualizando '\
            f'motorista id={id_motorista}...')

        dados = validar_json()

        NORMALIZACOES = {
            'nome': lambda v: formatar_nome(v),
            'telefone': lambda v: str(v).strip(),
            'categoria_cnh': lambda v: str(v).strip().upper(),
            'placa': lambda v: str(v).strip().upper(),
            'modelo_carro': lambda v: str(v).strip(),
            'ano_carro': lambda v: int(v)
        }

        REGRAS = {
            'nome': lambda v: v != '',
            'telefone': lambda v: re.fullmatch(r'\d{10,11}', v) is not None,
            'categoria_cnh': lambda v: v in ('A', 'B', 'C', 'D', 'E'),
            'placa': lambda v: re.fullmatch(
                r'[A-Z]{3}-?\d{4}|[A-Z]{3}\d[A-Z]\d{2}', v) is not None,
            'modelo_carro': lambda v: v != '',
            'ano_carro': lambda v: v >= 1980
        }

        enviados = {k: v for k, v in dados.items() if k in REGRAS and v is not None}

        if not enviados:
            logger.warning(f'[request_id={g.request_id}] Nenhum '\
                           f'campo enviado para a atualização.')
            return jsonify({'erro': 'Envie ao menos um campo para atualizar!'}), 400

        for campo, valor in enviados.items():
            try:
                valor = NORMALIZACOES[campo](valor)

                if not REGRAS[campo](valor):
                    raise ValueError

                enviados[campo] = valor

            except Exception:
                logger.warning(
                    f'[request_id={g.request_id}] Valor inválido '\
                    f'para {campo}: {dados.get(campo)}')
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400


        set_sql = ", ".join(f"{campo} = %s" for campo in enviados.keys())
        valores = list(enviados.values()) + [id_motorista]

        query = f"UPDATE motoristas SET {set_sql} WHERE id = %s AND status = 'ativo'"
        with conexao() as cursor:
            cursor.execute(query, valores)

            if cursor.rowcount == 0:
                cursor.execute(
                    'SELECT id FROM motoristas WHERE id = %s',
                    (id_motorista,))
                if not cursor.fetchone():
                    logger.warning(
                        f'[request_id={g.request_id}] Motorista '\
                        f'id={id_motorista} não encontrado.')
                    return jsonify({'erro': 'Motorista não encontrado!'}), 404
                logger.warning(
                    f'[request_id={g.request_id}] Motorista '\
                    f'id={id_motorista} bloqueado.')
                return jsonify(
                    {'erro': 'Motorista bloqueado não pode ser atualizado.'}), 409

            logger.info(
                f'[request_id={g.request_id}] Motorista '\
                f'id={id_motorista} atualizado com sucesso.')
            return '', 204

    except Exception:
        logger.error(
            f'[request_id={g.request_id}] Erro inesperado '\
            f'ao atualizar motorista:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao atualizar motorista!'}), 500


@app2.route('/admin/motoristas/<int:id_motorista>/bloquear', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('motorista', 'admin')
def bloquear_motorista_admin(id_motorista):
    try:
        logger.info(
            f'[request_id={g.request_id}] Bloqueando '\
            f'motorista id={id_motorista}...')
        with conexao() as cursor:
            cursor.execute(
                'SELECT status FROM motoristas WHERE id = %s',
                    (id_motorista,))
            motorista = cursor.fetchone()

            if not motorista:
                logger.warning(
                    f'[request_id={g.request_id}] Motorista '\
                    f'id={id_motorista} não encontrado.')
                return jsonify({'erro': 'Motorista não encontrado!'}), 404
            
            if motorista[0] == 'bloqueado':
                logger.warning(
                    f'[request_id={g.request_id}] Motorista '\
                    f'id={id_motorista} já está bloqueado.')
                return jsonify(
                    {'erro': 'Motorista bloqueado já está bloqueado!'}), 409
            
            cursor.execute('''
                UPDATE motoristas SET
                     status = 'bloqueado' WHERE id = %s''',
                     (id_motorista,))

            logger.info(f'[request_id={g.request_id}] Motorista bloqueado com sucesso.')
            return '', 204
        
    except Exception:
        logger.error(
            f'[request_id={g.request_id}] Erro inesperado '\
            f'ao bloquear motorista:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao bloquear motorista!'}), 500


@app2.route('/admin/motoristas/<int:id_motorista>/reativar', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('motorista', 'admin')
def reativar_motorista_admin(id_motorista):
    try:
        logger.info(
            f'[request_id={g.request_id}] Reativando '\
            f'motorista id={id_motorista}...')

        with conexao() as cursor:
            cursor.execute(
                'SELECT status FROM motoristas WHERE id = %s',
                (id_motorista,))
            
            motorista = cursor.fetchone()

            if not motorista:
                logger.warning(
                    f'[request_id={g.request_id}] Motorista '\
                    f'id={id_motorista} não encontrado.')
                return jsonify({'erro': 'Motorista não encontrado!'}), 404
            
            if motorista[0] == 'ativo':
                logger.warning(
                    f'[request_id={g.request_id}] Motorista '\
                    f'id={id_motorista} já está ativado.')
                return jsonify({'erro': 'Motorista já está ativado!'}), 409
            
            cursor.execute(
                "UPDATE motoristas SET status = 'ativo' WHERE id = %s",
                (id_motorista,))
            
            logger.info(
                f'[request_id={g.request_id}] Motorista '\
                f'id={id_motorista} reativado com sucesso.')
            return '', 204
        
    except Exception:
        logger.error(
            f'[request_id={g.request_id}] Erro inesperado '\
            f'ao reativar motorista:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao reativar motorista!'}), 500


register_erro_handlers(app2)


app3 = Flask('API3')


@app3.route('/admin/viagens', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def listar_viagens_admin():
    try:
        logger.info(f'[request_id={g.request_id}] Listando viagens...')

        try:
            page = int(request.args.get('page', 1))
            limit = int(request.args.get('limit', 20))
        except ValueError as erro:
            logger.warning(
                f'[request_id={g.request_id}] Parâmetros '\
                f'de páginação inválidos: {str(erro)}')
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400

        if page < 1 or limit < 1 or limit > 50:
            logger.warning(
                f'[request_id={g.request_id}] Parâmetros '\
                f'de páginação inválidos.')
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400
        
        offset = (page - 1) * limit

        with conexao() as cursor:
            cursor.execute('SELECT COUNT(*) FROM viagens')
            total = cursor.fetchone()[0]

            cursor.execute('''
                SELECT id, id_passageiro, id_motorista, km, valor_por_km,
                       total, status, criado_em, status_atualizado_em
                    FROM viagens ORDER BY criado_em DESC
                    LIMIT %s OFFSET %s''', (limit, offset))
            
            dados = [{
                'id': v[0],
                'id_passageiro': v[1],
                'id_motorista': v[2],
                'km': v[3],
                'valor_por_km': v[4],
                'total': v[5],
                'status': v[6],
                'criado_em':  v[7],
                'status_atualizado_em': v[8]
            } for v in cursor.fetchall()]

            total_pages = math.ceil(total / limit) if limit else 0

            logger.info(
                f'[request_id={g.request_id}] Listagem de viagens bem-sucedida.')
            return jsonify({
                'data': dados,
                'pagination': {
                    'page': page,
                    'limit': limit,
                    'total': total,
                    'total_pages': total_pages,
                    'has_next': page < total_pages,
                    'has_prev': page > 1
                }
            }), 200

    except Exception:
        logger.error(f'[request_id={g.request_id}] Erro '\
                     f'inesperado ao listar viagens:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao listar viagens!'}), 500


@app3.route('/admin/viagens/<int:id_viagem>', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def buscar_viagem_admin(id_viagem):
    try:
        logger.info(
            f'[request_id={g.request_id}] Buscando viagem id={id_viagem}...')

        with conexao() as cursor:
            cursor.execute('''
                SELECT id, id_passageiro, id_motorista, km, valor_por_km,
                       total, status, criado_em, status_atualizado_em
                    FROM viagens WHERE id = %s''', (id_viagem,))

            dado = cursor.fetchone()

            if not dado:
                logger.warning(f'[request_id={g.request_id}] Viagem '\
                               f'id={id_viagem} não encontrada.')
                return jsonify({'erro': 'Viagem não encontrada!'}), 404

            logger.info(
                f'[request_id={g.request_id}] Busca de viagem bem-sucedida.')
            return jsonify({
                'id': dado[0],
                'id_passageiro': dado[1],
                'id_motorista': dado[2],
                'km': dado[3],
                'valor_por_km': dado[4],
                'total': dado[5],
                'status': dado[6],
                'criado_em': dado[7],
                'status_atualizado_em': dado[8]
            }), 200

    except Exception:
        logger.error(
            f'[request_id={g.request_id}] Erro '\
            f'inesperado ao buscar viagem:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao buscar viagem!'}), 500


@app3.route('/admin/viagens/<int:id_viagem>/detalhes', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def detalhar_viagem_admin(id_viagem):
    try:
        logger.info(
            f'[request_id={g.request_id}] Detalhando viagem id={id_viagem}...')

        with conexao() as cursor:
            cursor.execute('''
                SELECT v.id, v.id_passageiro, v.id_motorista, v.km, v.valor_por_km,
                       v.total, v.status, v.status_atualizado_em, e.tipo, e.rua,
                       e.numero, e.bairro, e.cidade, e.estado, e.criado_em,
                       e.endereco_atualizado_em
                    FROM viagens v INNER JOIN viagens_enderecos e ON v.id = e.id_viagem
                    WHERE v.id = %s ORDER BY e.tipo ASC''', (id_viagem,))
            
            rows = cursor.fetchall()

            if not rows:
                logger.warning(
                    f'[request_id={g.request_id}] Viagem '\
                    f'id={id_viagem} não encontrada.')
                return jsonify({'erro': 'Viagem não encontrada!'}), 404
            
            viagem = {
                'id': rows[0][0],
                'id_passageiro': rows[0][1],
                'id_motorista': rows[0][2],
                'km': rows[0][3],
                'valor_por_km': rows[0][4],
                'total': rows[0][5],
                'status': rows[0][6],
                'status_atualizado_em': rows[0][7],
                'enderecos': {}
            }

            for r in rows:
                if r[8] not in viagem['enderecos']:
                    viagem['enderecos'][r[8]] = {
                        'rua': r[9],
                        'numero': r[10],
                        'bairro': r[11],
                        'cidade': r[12],
                        'estado': r[13],
                        'criado_em': r[14],
                        'endereco_atualizado_em': r[15]
                    }

            logger.info(f'[request_id={g.request_id}] Detalhes '\
                        f'de viagem id={id_viagem} retornados com sucesso.')
            return jsonify(viagem), 200
    
    except Exception:
        logger.error(
            f'[request_id={g.request_id}] Erro '\
            f'inesperado ao detalhar viagem:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao detalhar viagem!'}), 500
    

@app3.route('/admin/viagens', methods=['POST'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def criar_viagem_admin():
    try:
        logger.info(f'[request_id={g.request_id}] Criando viagem...')

        dados = validar_json()

        if 'enderecos' not in dados or not dados['enderecos']:
            logger.warning(f'[request_id={g.request_id}] Endereços não enviado.')
            return jsonify({'erro': 'Viagens deve ter enderecos!'}), 400

        if not isinstance(dados['enderecos'], list):
            logger.warning(f'[request_id={g.request_id}] Endereços deve ser uma lista.')
            return jsonify({'erro': 'Endereços deve ser uma lista!'}), 400
        
        tipo = [str(e.get('tipo')).strip().lower() for e in dados['enderecos']]
        if tipo.count('origem') != 1 or tipo.count('destino') != 1:
            logger.warning(
                f'[request_id={g.request_id}] Viagem '\
                 'deve ter exatamente uma origem e um destino.')
            return jsonify({'erro':
                'Viagem deve ter exatamente uma origem e um destino!'}), 400

        NORMALZACOES_ENDERECOS = {
            'tipo': lambda v: str(v).strip().lower(),
            'rua': lambda v: str(v).strip(),
            'numero': lambda v: str(v).strip(),
            'bairro': lambda v: str(v).strip(),
            'cidade': lambda v: formatar_nome(v),
            'estado': lambda v: str(v).strip().upper()
        }

        REGRAS_ENDERECOS = {
            'tipo': lambda v: v in ('origem', 'destino'),
            'rua': lambda v: v != '',
            'numero': lambda v: v != '',
            'bairro': lambda v: v != '',
            'cidade': lambda v: v != '',
            'estado': lambda v: re.fullmatch(r'[A-Z]{2}', v) is not None
        }

        NORMALIZACOES_VIAGENS = {
            'id_passageiro': lambda v: int(v),
            'id_motorista': lambda v: int(v),
            'km': lambda v: Decimal(str(v)).quantize(Decimal('0.01')),
            'valor_por_km': lambda v: Decimal(str(v)).quantize(Decimal('0.01'))
        }

        REGRAS_VIAGENS = {
            'id_passageiro': lambda v: v > 0,
            'id_motorista': lambda v: v > 0,
            'km': lambda v: v > 0,
            'valor_por_km': lambda v: v > 0
        }

        faltando = [c for c in REGRAS_VIAGENS if c not in dados or dados[c] is None]

        if faltando:
            logger.warning(
                f"[request_id={g.request_id}] "\
                f"Campos obrigatórios: {', '.join(faltando)}")
            return jsonify({'erro': f"Campos obrigatórios: {', '.join(faltando)}"}), 400

        for campo, regra in REGRAS_VIAGENS.items():
            try:
                valor = dados[campo]
                valor = NORMALIZACOES_VIAGENS[campo](valor)
        
                if not regra(valor):
                    raise ValueError

                dados[campo] = valor

            except Exception:
                logger.warning(
                    f'[request_id={g.request_id}] Valor '\
                    f'inválido para {campo}: {dados.get(campo)}')
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400

        with conexao() as cursor:
            cursor.execute('''
                SELECT status FROM passageiros WHERE id = %s''',
                        (dados['id_passageiro'],))

            passageiro = cursor.fetchone()

            if not passageiro:
                logger.warning(
                    f"[request_id={g.request_id}] Passageiro "\
                    f"{dados['id_passageiro']} não encontrado.")
                return jsonify({'erro': 'Passageiro não encontrado!'}), 404
            
            if passageiro[0] == 'bloqueado':
                logger.warning(
                    f"[request_id={g.request_id}] Passageiro "\
                    f"id={dados['id_passageiro']} bloqueado.")
                return jsonify({'erro': 'Passageiro inativo para viagem!'}), 409
            
            cursor.execute('''
                SELECT id FROM viagens WHERE id_passageiro = %s
                    AND status IN ('criada', 'em_andamento', 'aguardando_pagamento')
                    FOR UPDATE''',
                (dados['id_passageiro'],))
            
            if cursor.fetchone():
                logger.warning(
                    f"[request_id={g.request_id}] Viagem de passageiro "\
                    f"id={dados['id_passageiro']} já existe.")
                return jsonify(
                    {'erro': 'Viagem de passageiro já existe!'}
                    ), 409

            cursor.execute('''
                SELECT status
                    FROM motoristas WHERE id = %s''',
                    (dados['id_motorista'],))
            
            motorista = cursor.fetchone()

            if not motorista:
                logger.warning(
                    f"[request_id={g.request_id}] Motorista "\
                    f"{dados['id_motorista']} não encontrado.")
                return jsonify({'erro': 'Motorista não encontrado!'}), 404
            
            if motorista[0] == 'bloqueado':
                logger.warning(
                    f"[request_id={g.request_id}] Motorista "\
                    f"id={dados['id_motorista']} bloqueado.")
                return jsonify({'erro': 'Motorista inativo para viagem!'}), 409
            
            cursor.execute('''
                SELECT id FROM viagens WHERE id_motorista = %s
                    AND status IN ('criada', 'em_andamento', 'aguardando_pagamento')
                    FOR UPDATE''',
                    (dados['id_motorista'],))
            
            if cursor.fetchone():
                logger.warning(
                    f"[request_id={g.request_id}] Motorista "\
                    f"id={dados['id_motorista']} não está disponível.")
                return jsonify({'erro': 'Motorista não está disponível no momento!'}), 409

            try:
                km = Decimal(str(dados['km'])).quantize(Decimal('0.01'))
                valor_por_km = Decimal(str(dados['valor_por_km'])).quantize(
                    Decimal('0.01'))
            except InvalidOperation as erro:
                logger.warning(
                    f'[request_id={g.request_id}] Erro '\
                    f'ao válidar dados: {str(erro)}')
                return jsonify({'erro': 'Erro ao válidar dados enviados!'}), 400

            total = (valor_por_km * km).quantize(Decimal('0.01'))

            cursor.execute('''
                    INSERT INTO viagens 
                        (id_passageiro, id_motorista, km,
                        valor_por_km, total, status) 
                        VALUES (%s, %s, %s, %s, %s, 'criada')
                    ''', (dados['id_passageiro'], dados['id_motorista'], km,
                        valor_por_km, total))
            
            id_viagem = cursor.lastrowid

            for endereco in dados['enderecos']:
                faltando = [c for c in REGRAS_ENDERECOS if c not in endereco
                            or endereco[c] is None]
                
                if faltando:
                    logger.warning(
                        f"[request_id={g.request_id}] Campos "\
                        f"obrigatórios no endereço: {', '.join(faltando)}")
                    return jsonify(
                        {'erro': f'''Campos obrigatórios no endereço:
                                     {', '.join(faltando)}'''}), 400
                
                for campo, regra in REGRAS_ENDERECOS.items():
                    try:
                        valor = endereco[campo]
                        valor = NORMALZACOES_ENDERECOS[campo](valor)

                        if not regra(valor):
                            raise ValueError
                        
                        endereco[campo] = valor
                    
                    except Exception:
                        logger.warning(
                            f'[request_id={g.request_id}] Valor '\
                            f'inválido para {campo}: {endereco.get(campo)}')
                        return jsonify({'erro': f'Valor inválido para {campo}!'}), 400

                cursor.execute('''
                    INSERT INTO viagens_enderecos (id_viagem, tipo,
                        rua, numero, bairro, cidade, estado)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)''',
                        (id_viagem,
                        endereco['tipo'],
                        endereco['rua'],
                        endereco['numero'],
                        endereco['bairro'],
                        endereco['cidade'],
                        endereco['estado']))

            logger.info(
                f'[request_id={g.request_id}] Viagem '
                f'id={id_viagem} criada com sucesso.')
            return jsonify({
                'mensagem': 'Viagem criada com sucesso!',
                'id': id_viagem,
                'total': total
            }), 201

    except Exception:
        logger.error(
            f'[request_id={g.request_id}] Erro '\
            f'inesperado ao criar viagem:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao criar viagem!'}), 500
    

@app3.route('/admin/viagens/<int:id_viagem>/enderecos/origem', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def atualizar_endereco_origem_admin(id_viagem):
    try:
        logger.info(
            f'[request_id={g.request_id}] Atualizando '\
            f'endereço de viagem id={id_viagem} do tipo origem...')
        
        dados = validar_json()

        NORMALIZACOES = {
            'rua': lambda v: str(v).strip(),
            'numero': lambda v: str(v).strip(),
            'bairro': lambda v: str(v).strip(),
            'cidade': lambda v: formatar_nome(v),
            'estado': lambda v: str(v).strip().upper()
        }

        REGRAS = {
            'rua': lambda v: v != '',
            'numero': lambda v: v != '',
            'bairro': lambda v: v != '',
            'cidade': lambda v: v != '',
            'estado': lambda v: re.fullmatch(r'[A-Z]{2}', v) is not None
        }

        enviados = {k: v for k, v in dados.items() if k in REGRAS and v is not None}

        if not enviados:
            logger.warning(
                f"[request_id={g.request_id}] Nenhum "\
                f"campo enviado para a atualização.")
            return jsonify({'erro': 'Envie ao menos um campo para atualizar!'}), 400
        
        for campo, valor in enviados.items():
            try:
                valor = NORMALIZACOES[campo](valor)

                if not REGRAS[campo](valor):
                    raise ValueError
                
                enviados[campo] = valor

            except Exception:
                logger.warning(
                    f'[request_id={g.request_id}] Valor '\
                    f'inválido para {campo}: {dados.get(campo)}')
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400
            
        set_sql = f', '.join(f"{campo} = %s" for campo in enviados.keys())
        valores = list(enviados.values()) + [id_viagem]
        query = f"UPDATE viagens_enderecos SET {set_sql} "\
                    "WHERE id_viagem = %s AND tipo = 'origem'"

        with conexao() as cursor:
            cursor.execute(
                "SELECT status FROM viagens WHERE id = %s FOR UPDATE",
                 (id_viagem,))
            
            status = cursor.fetchone()

            if not status:
                logger.warning(
                    f'[request_id={g.request_id}] Viagem '\
                    f'id={id_viagem} não encontrada.')
                return jsonify({'erro': 'Viagem não encontrada!'}), 404
            
            if status[0] != 'criada':
                logger.warning(
                    f'[request_id={g.request_id}] Endereço '\
                    f'de viagem id={id_viagem} não pode ser alterado.')
                return jsonify(
                    {'erro': 'Endereço só pode ser alterado com a viagem criada!'}), 409
            
            cursor.execute(
                "SELECT id FROM viagens_enderecos WHERE id_viagem = %s"
                "   AND tipo = 'origem' FOR UPDATE",
                (id_viagem,))

            if not cursor.fetchone():
                logger.warning(
                    f'[request_id={g.request_id}] Endereço de viagem '\
                    f'id={id_viagem} do tipo origem não encontrado.')
                return jsonify({
                    'erro': 'Endereço de viagem do tipo origem não encontrado!'}), 404
            
            cursor.execute(query, valores)

            logger.info(
                f'[request_id={g.request_id}] Endereço de viagem '\
                f'id={id_viagem} do tipo origem atualizado com sucesso.')
            return '', 204
        
    except Exception:
        logger.error(
            f'[request_id={g.request_id}] Erro inesperado ao atualizar '\
            f'endereço de viagem do tipo origem:', exc_info=True)
        return jsonify({
            'erro': '''Erro inesperado ao atualizar endereço
                       de viagem do tipo origem!'''}), 500
    

@app3.route('/admin/viagens/<int:id_viagem>/enderecos/destino', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def atualizar_endereco_destino_admin(id_viagem):
    try:
        logger.info(
            f'[request_id={g.request_id}] Atualizando endereço '\
            f'de viagem id={id_viagem} do tipo destino...')

        dados = validar_json()

        NORMALIZACOES = {
            'rua': lambda v: str(v).strip(),
            'numero': lambda v: str(v).strip(),
            'bairro': lambda v: str(v).strip(),
            'cidade': lambda v: formatar_nome(v),
            'estado': lambda v: str(v).strip().upper()
        }

        REGRAS = {
            'rua': lambda v: v != '',
            'numero': lambda v: v != '',
            'bairro': lambda v:  v != '',
            'cidade': lambda v: v != '',
            'estado': lambda v: re.fullmatch(r'[A-Z]{2}', v) is not None
        }

        enviados = {k: v for k, v in dados.items() if k in REGRAS and v is not None}

        if not enviados:
            logger.warning(f'[request_id={g.request_id}] Nenhum '\
                           f'campo enviado para a atualização.')
            return jsonify({'erro': 'Envie ao menos um campo para atualizar!'}), 400
        
        for campo, valor in enviados.items():
            try:
                valor = NORMALIZACOES[campo](valor)

                if not REGRAS[campo](valor):
                    raise ValueError

                enviados[campo] = valor

            except Exception:
                logger.warning(
                    f'[request_id={g.request_id}] Valor '\
                    f'inválido para {campo}: {dados.get(campo)}.')
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400
            
        set_sql = f', '.join(f"{campo} = %s" for campo in enviados.keys())
        valores = list(enviados.values()) + [id_viagem]
        query = f"UPDATE viagens_enderecos SET {set_sql} "\
                    "WHERE id_viagem = %s AND tipo = 'destino'"
        
        with conexao() as cursor:
            cursor.execute(
                'SELECT status FROM viagens WHERE id = %s FOR UPDATE', 
                (id_viagem,))
            
            status = cursor.fetchone()

            if not status:
                logger.warning(
                    f'[request_id={g.request_id}] Viagem '\
                    f'id={id_viagem} não encontrada.')
                return jsonify({'erro': 'Viagem não encontrada!'}), 404
            
            if status[0] != 'criada':
                logger.warning(
                    f'[request_id={g.request_id}] Endereço de viagem '\
                    f'id={id_viagem} não pode ser alterado.')
                return jsonify(
                    {'erro': 'Endereço só pode ser alterado com a viagem criada!'}), 409
            
            cursor.execute(
                "SELECT id FROM viagens_enderecos WHERE id_viagem = %s"
                "  AND tipo = 'destino' FOR UPDATE", 
                (id_viagem,))
            
            if not cursor.fetchone():
                logger.warning(
                    f'[request_id={g.request_id}] Endereço de viagem '\
                    f'id={id_viagem} do tipo destino não encontrado.')
                return jsonify(
                    {'erro': 'Endereço de viagem do tipo destino não encontrado.'}), 404
            
            cursor.execute(query, valores)

            logger.info(
                f'[request_id={g.request_id}] Endereço de viagem '\
                f'id={id_viagem} do tipo destino atualizado com sucesso.')
            return '', 204
    
    except Exception:
        logger.error(
            f'[request_id={g.request_id}] Erro inesperado ao atualizar '\
            f'endereço de viagem do tipo destino:', exc_info=True)
        return jsonify(
            {'erro': '''Erro inesperado ao atualizar endereço
                        de viagem do tipo destino!'''}), 500
        

@app3.route('/admin/viagens/<int:id_viagem>/cancelar', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def cancelar_viagem_admin(id_viagem):
    try:
        logger.info(
            f'[request_id={g.request_id}] Cancelar viagem com id={id_viagem}...')

        with conexao() as cursor:
            cursor.execute(
                "UPDATE viagens SET status = 'cancelada' WHERE id = %s" \
                "   AND status = 'criada'", (id_viagem,))
            
            if cursor.rowcount == 0:
                cursor.execute('SELECT id FROM viagens WHERE id = %s', (id_viagem,))
                if not cursor.fetchone():
                    logger.warning(f'[request_id={g.request_id}] Viagem '\
                                   f'id={id_viagem} não encontrada.')
                    return jsonify({'erro': 'Viagem não encontrada!'}), 404
                logger.warning(
                    f'[request_id={g.request_id}] Viagem id={id_viagem} já cancelada, '\
                    'finalizada, iniciada ou aguardando pagamento não pode ser cancelada.')
                return jsonify(
                    {'erro': '''Viagem já cancelada, finalizada,
                      iniciada ou aguardando pagamento não pode ser cancelada!'''}), 409
            
            logger.info(f'[request_id={g.request_id}] Viagem cancelada com sucesso.')
            return '', 204
    
    except Exception:
        logger.error(f'[request_id={g.request_id}] Erro '\
                     f'inesperado ao cancelar viagem:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao cancelar viagem!'}), 500


@app3.route('/admin/viagens/<int:id_viagem>/iniciar', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def iniciar_viagem_admin(id_viagem):
    try:
        logger.info(
            f'[request_id={g.request_id}] Iniciando viagem com id={id_viagem}...')

        with conexao() as cursor:
            cursor.execute(
                "UPDATE viagens SET status = 'em_andamento' WHERE id = %s"\
                "   AND status = 'criada'",
                (id_viagem,))
            
            if cursor.rowcount == 0:
                cursor.execute(
                    'SELECT id FROM viagens WHERE id = %s',
                    (id_viagem,))
                if not cursor.fetchone():
                    logger.warning(
                        f'[request_id={g.request_id}] '\
                        f'Viagem id={id_viagem} não encontrada.')
                    return jsonify({'erro': 'Viagem não encontrada!'}), 404
                logger.warning(f'[request_id={g.request_id}] Viagem '\
                              f'id={id_viagem} precisar estar criada.')
                return jsonify(
                    {'erro': 'Viagem precisar estar criada para ser iniciada!'}), 409
            
            logger.info(f'[request_id={g.request_id}] Viagem iniciada com sucesso.')
            return '', 204
            
    except Exception:
        logger.error(f'[request_id={g.request_id}] Erro '\
                     f'inesperado ao iniciar viagem:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao iniciar viagem!'}), 500
    

@app3.route('/admin/viagens/<int:id_viagem>/aguardando-pagamento', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def aguardando_pagamento_viagem_admin(id_viagem):
    try:
        logger.info(
            f'[request_id={g.request_id}] Aguardando '\
            f'pagamento de viagem id={id_viagem}...')

        with conexao() as cursor:
            cursor.execute(
                "UPDATE viagens SET status = 'aguardando_pagamento' WHERE id = %s"\
                "   AND status = 'em_andamento'",
                (id_viagem,))
            
            if cursor.rowcount == 0:
                cursor.execute(
                    'SELECT id FROM viagens WHERE id = %s',
                    (id_viagem,))
                if not cursor.fetchone():
                    logger.warning(
                        f'[request_id={g.request_id}] Viagem '\
                        f'id={id_viagem} não encontrada.')
                    return jsonify({'erro': 'Viagem não encontrada!'}), 404
                logger.warning(
                    f'[request_id={g.request_id}] Viagem '\
                    f'id={id_viagem} não está em_andamento.')
                return jsonify(
                    {'erro': 'Viagem deve estar em_andamento para aguardar pagamento!'}
                    ), 409
                
            logger.info(
                f'[request_id={g.request_id}] Viagem '\
                f'id={id_viagem} aguardando pagamento.')
            return '', 204
            
    except Exception:
        logger.error(
            f'[request_id={g.request_id}] Erro inesperado '\
            f'ao aguardar pagamento de viagem:', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao aguardar pagamento de viagem!'}), 500
    

register_erro_handlers(app3)


app4 = Flask('API4')


@app4.route('/pagamentos/pix/passageiros/<int:id_passageiro>', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro')
def listar_pagamentos_pix_passageiro(id_passageiro):
    try:
        logger.info(
            f'request_id={g.request_id} | listando pagamentos '\
            f'PIX de passageiro com id={id_passageiro}...')
        
        if g.id_passageiro != id_passageiro:
            logger.warning(f'request_id={g.request_id} | acesso não autorizado.')
            return jsonify({'erro': 'Acesso não autorizado!'}), 403
        
        try:
            page = int(request.args.get('page', 1))
            limit = int(request.args.get('limit', 20))
        except ValueError:
            logger.warning('Parâmetros de páginação inválidos.')
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400

        if page < 1 or limit < 1 or limit > 50:
            logger.warning('Parâmetros de páginação inválidos.')
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400

        offset = (page - 1) * limit

        with conexao() as cursor:
            cursor.execute(
                "SELECT id, id_viagem, id_passageiro, txid, idempotency_key, "\
                        "valor, qr_code_payload, status, liquidado_em, "\
                        "expira_em, expirado_em, criado_em, atualizado_em "\
                    "FROM pagamentos_pix WHERE id_passageiro = %s "\
                    "AND status IN ('confirmado', 'pendente', 'expirado') " \
                    "ORDER BY criado_em DESC LIMIT %s OFFSET %s",
                    (id_passageiro, limit, offset))
            
            dados = [{
                'id': p[0],
                'id_viagem': p[1],
                'id_passageiro': p[2],
                'txid': p[3],
                'idempotency_key': p[4],
                'valor': p[5],
                'qr_code_payload': p[6],
                'status': p[7],
                'liquidado_em': p[8],
                'expira_em': p[9],
                'expirado_em': p[10],
                'criado_em': p[11],
                'atualizado_em': p[12]
            } for p in cursor.fetchall()]

            if not dados:
                logger.info(
                    f'request_id={g.request_id} | nenhum pagamento '\
                     'via PIX encontrado.')
                return jsonify([]), 200
            
            logger.info(
                f'request_id={g.request_id} | listagem de pagamentos '\
                'via PIX bem-sucedida.')
            return jsonify(dados), 200
    
    except Exception as erro:
        logger.error(f'request_id={g.request_id} | erro inesperado '\
                     f'ao listar pagamentos via PIX: {str(erro)}')
        return jsonify({'erro': 'Erro inesperado ao listar pagamentos PIX!'}), 500
    

@app4.route('/passageiros/<int:id_passageiro>/pagamentos/pix/<int:id_pagamento_pix>',
             methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro')
def buscar_pagamento_pix_passageiro(id_passageiro, id_pagamento_pix):
    try:
        logger.info(f'request_id={g.request_id} | '\
                     f'buscando pagamento PIX de passageiro com id={id_passageiro}')
        
        if g.id_passageiro != id_passageiro:
            logger.warning(f'request_id={g.request_id} | acesso não autorizado.')
            return jsonify({'erro': 'Acesso não autorizado!'}), 403
        
        with conexao() as cursor:
            cursor.execute('''
                SELECT id, id_viagem, id_passageiro, txid, idempotency_key,
                    valor, qr_code_payload, status, liquidado_em, expira_em,
                    expirado_em, criado_em, atualizado_em
                FROM pagamentos_pix WHERE id = %s AND id_passageiro = %s
                AND status IN ('confirmado', 'pendente', 'expirado')''',
                (id_pagamento_pix, id_passageiro))
            
            dado = cursor.fetchone()

            if not dado:
                logger.warning(f'request_id={g.request_id} | '\
                               f'pagamento PIX id={id_pagamento_pix} não encontrado.')
                return jsonify({'erro': 'Pagamento PIX não encontrado!'}), 404
            
            logger.info(f'request_id={g.request_id} | '\
                        f'busca de pagamento PIX id={id_pagamento_pix} bem-sucedida.')
            return jsonify({
                'id': dado[0],
                'id_viagem': dado[1],
                'id_passageiro': dado[2],
                'txid': dado[3],
                'idempotency_key': dado[4],
                'valor': dado[5],
                'qr_code_payload': dado[6],
                'status': dado[7],
                'liquidado_em': dado[8],
                'expira_em': dado[9],
                'expirado_em': dado[10],
                'criado_em': dado[11],
                'atualizado_em': dado[12]
            }), 200
    
    except Exception as erro:
        logger.error(f'request_id={g.request_id} | '\
                     f'erro inesperado ao buscar pagamento PIX: {str(erro)}')
        return jsonify({'erro': 'Erro inesperado ao buscar pagamento PIX!'}), 500


@app4.route('/admin/pagamentos/pix', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def listar_pagamentos_pix_admin():
    try:
        logger.info(f'request_id={g.request_id} | listando pagamentos PIX...')

        try:
            page = int(request.args.get('page', 1))
            limit = int(request.args.get('limit', 20))
        except ValueError:
            logger.warning('Parâmetros de páginação inválidos.')
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400

        if page < 1 or limit < 1 or limit > 50:
            logger.warning('Parâmetros de paginação inválidos.')
            return jsonify({'erro': 'Parâmetros de paginação inválidos!'}), 400
        
        offset = (page - 1) * limit

        with conexao() as cursor:
            cursor.execute('''
                SELECT id, id_viagem, id_passageiro, txid, idempotency_key,
                       valor, qr_code_payload, status, liquidado_em, expira_em,
                       expirado_em, criado_em, atualizado_em
                    FROM pagamentos_pix ORDER BY criado_em DESC
                    LIMIT %s OFFSET %s''', (limit, offset))
            
            dados = [{
                'id': p[0],
                'id_viagem': p[1],
                'id_passageiro': p[2],
                'txid': p[3],
                'idempotency_key': p[4],
                'valor': p[5],
                'qr_code_payload': p[6],
                'status': p[7],
                'liquidado_em': p[8],
                'expira_em': p[9],
                'expirado_em': p[10],
                'criado_em': p[11],
                'atualizado_em': p[12]
            } for p in cursor.fetchall()]

            if not dados:
                logger.info(f'request_id={g.request_id} | '\
                            'Nenhum pagamento PIX encontrado.')
                return jsonify([]), 200

            logger.info(f'request_id={g.request_id} | '\
                        'listagem de pagamentos PIX bem-sucedida.')
            return jsonify(dados), 200

    except Exception as erro:
        logger.error(f'request_id={g.request_id} | '\
                     f'erro inesperado ao listar pagamentos PIX: {str(erro)}')
        return jsonify({'erro': 'Erro inesperado ao listar pagamentos PIX!'}), 500


@app4.route('/admin/pagamentos/pix/<int:id_pagamento_pix>', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def buscar_pagamento_pix_admin(id_pagamento_pix):
    try:
        logger.info(
            f'request_id={g.request_id} | '\
            f'buscando pagamento PIX com id={id_pagamento_pix}...')

        with conexao() as cursor:
            cursor.execute('''
                SELECT id, id_viagem, id_passageiro, txid, idempotency_key, 
                       valor, qr_code_payload, status, liquidado_em, expira_em, 
                       expirado_em, criado_em, atualizado_em
                    FROM pagamentos_pix WHERE id = %s''',
                    (id_pagamento_pix,))
            
            dado = cursor.fetchone()

            if not dado:
                logger.warning(
                    f'request_id={g.request_id} | '\
                    f'pagamento PIX id={id_pagamento_pix} não encontrado.')
                return jsonify({'erro': 'Pagamento PIX não encontrado!'}), 404
            
            logger.info(
                f'request_id={g.request_id} | '\
                f'busca de pagamento PIX id={id_pagamento_pix} bem-sucedida.')
            return jsonify({
                'id': dado[0],
                'id_viagem': dado[1],
                'id_passageiro': dado[2],
                'txid': dado[3],
                'idempotency_key': dado[4],
                'valor': dado[5],
                'qr_code_payload': dado[6],
                'status': dado[7],
                'liquidado_em': dado[8],
                'expira_em': dado[9],
                'expirado_em': dado[10],
                'criado_em': dado[11],
                'atualizado_em': dado[12]
            }), 200
        
    except Exception as erro:
        logger.error(
            f'request_id={g.request_id} | erro inesperado '\
            f'ao buscar pagamento PIX: {str(erro)}')
        return jsonify({'erro': 'Erro inesperado ao buscar pagamento PIX!'}), 500
    

@app4.route('/admin/pagamentos/pix/<int:id_pagamento_pix>/ajuste', methods=['POST'])
@limiter.limit('100 per hour')
@rota_protegida('admin')
def ajustar_pagamento_pix_admin(id_pagamento_pix):
    try:
        logger.info(
            f'request_id={g.request_id} | ajuste financeiro pix id={id_pagamento_pix}')
        
        dados = validar_json()

        NORMALIZACOES = {
            'valor': lambda v: Decimal(str(v)).quantize(Decimal('0.01')),
            'descricao': lambda v: str(v).strip(),
            'impacto_saldo': lambda v: str(v).strip().lower()
        }

        REGRAS = {
            'valor': lambda v: v > 0,
            'descricao': lambda v: v != '',
            'impacto_saldo': lambda v: v in ('disponivel', 'bloqueado')
        }

        faltando = [c for c in REGRAS if c not in dados or dados[c] is None]

        if faltando:
            logger.warning(f"request_id={g.request_id} | "\
                           f"campos obrigatórios: {', '.join(faltando)}")
            return jsonify({'erro': f"Campos obrigatórios: {', '.join(faltando)}"}), 400
        
        for campo, regra in REGRAS.items():
            try:
                valor = dados[campo]
                valor = NORMALIZACOES[campo](valor)

                if not regra(valor):
                    raise

                dados[campo] = valor

            except Exception:
                logger.warning(f'request_id={g.request_id} | valor inválido para {campo}: {dados.get(campo)}')
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400
            
        with conexao() as cursor:
            try:
                cursor.execute('START TRANSACTION')

                cursor.execute(
                    'SELECT status FROM pagamentos_pix WHERE id = %s FOR UPDATE',
                    (id_pagamento_pix,))
                
                pagamento = cursor.fetchone()

                if not pagamento:
                    logger.warning(f'request_id={g.request_id} pagamento PIX '\
                                   f'id={id_pagamento_pix} não encontrado.')
                    raise NotFound('Pagamento PIX não encontrado!')
                
                status = pagamento[0]

                if status != 'confirmado':
                    logger.warning(f'request_id={g.request_id} | pagamento PIX '\
                                   f'id={id_pagamento_pix} não confirmado '\
                                   f'não pode ser ajustado')
                    raise Conflict('Ajuste permitido apenas para PIX confirmado.')
                
                cursor.execute('''
                    SELECT v.id_motorista FROM viagens v
                        INNER JOIN pagamentos_pix p ON v.id = p.id_viagem
                        WHERE p.id = %s''', (id_pagamento_pix,))
                
                viagem = cursor.fetchone()

                if not viagem:
                    logger.warning(f'request_id={g.request_id} | viagem do pagamento PIX '\
                                  f'id={id_pagamento_pix} não encontrada.')
                    raise NotFound('Viagem do pagamento PIX não encontrada!')
                
                cursor.execute(
                    "SELECT id FROM movimentacoes_financeiras"\
                    "   WHERE id_pagamento_pix = %s AND tipo = 'ajuste'"\
                    "   FOR UPDATE",
                        (id_pagamento_pix,))
                
                if cursor.fetchone():
                    logger.warning(f'request_id={g.request_id} | pagamento PIX '\
                                   f'id={id_pagamento_pix} já foi ajustado.')
                    raise Conflict('Pagamento PIX já foi ajustado!')
                
                cursor.execute('''
                    INSERT INTO movimentacoes_financeiras
                        (id_pagamento_pix, id_motorista, tipo, origem,
                         status, valor, impacto_saldo, descricao)
                         VALUES
                         (%s, %s, 'ajuste', 'manual', 'confirmada',
                          %s, %s, %s)''',
                         (id_pagamento_pix, viagem[0], dados['valor'],
                         dados['impacto_saldo'], dados['descricao']))
                
                cursor.execute('COMMIT')

            except Exception:
                cursor.execute('ROLLBACK')
                raise

            logger.info(
                f"request_id={g.request_id} | "\
                f"EVENT=PIX_ADJUSTMENT pagamento={id_pagamento_pix} "\
                f"valor={dados['valor']} impacto_saldo={dados['impacto_saldo']}")
            return jsonify({'mensagem': 'Ajuste realizado com sucesso!'}), 201
        
    except (NotFound, Conflict) as erro:
        logger.warning(f'request_id={g.request_id} | '\
                       f'erro de válidação de dados: {erro.description}')
        return jsonify({'erro': erro.description}), erro.code
    
    except Exception as erro:
        logger.error(f'request_id={g.request_id} | '\
                     f'erro inesperado ao ajustar pagamento PIX: {str(erro)}')
        return jsonify({'erro': 'Erro inesperado ao ajustar pagamento PIX!'}), 500


@app4.route('/admin/pagamentos/pix', methods=['POST'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def criar_pagamento_pix_admin():
    try:
        logger.info(f'request_id={g.request_id} | criando pagamento PIX...')

        dados = validar_json()

        if 'id_viagem' not in dados or dados['id_viagem'] is None:
            logger.warning(f'request_id={g.request_id} | id_viagem inválido.')
            return jsonify({'erro': 'Campo id_viagem válido é obrigatório!'}), 400
        
        try:
            dados['id_viagem'] = int(dados['id_viagem'])
        except ValueError:
            logger.warning(f'request_id={g.request_id} | id_viagem inválido.')
            return jsonify({'erro': 'Id_viagem inválido!'}), 400

        with conexao() as cursor:
            try:
                cursor.execute('START TRANSACTION')

                cursor.execute(
                    "SELECT id FROM pagamentos_pix WHERE id_viagem = %s" \
                    "   AND status = 'pendente'", (dados['id_viagem'],))
                
                if cursor.fetchone():
                    logger.warning(
                        f"request_id={g.request_id} | pagamento PIX para viagem "\
                        f"id={dados['id_viagem']} já existe.")
                    raise Conflict('Já existe um pagamento PIX pendente para esta viagem!')
                
                cursor.execute(
                    "SELECT id_passageiro, id_motorista, total, status" \
                    " FROM viagens WHERE id = %s FOR UPDATE",
                    (dados['id_viagem'],))
                
                viagem = cursor.fetchone()
                
                if not viagem:
                    logger.warning(
                        f"request_id={g.request_id} | Viagem "\
                        f"id={dados['id_viagem']} não encontrada.")
                    raise NotFound('Viagem não encontrada!')
                
                id_passageiro, id_motorista, total, status = viagem

                if status != 'aguardando_pagamento':
                    logger.warning(
                        f"request_id={g.request_id} | Viagem id={dados['id_viagem']} "\
                         "não está aguardando pagamento.")
                    raise Conflict('Viagem não está aguardando pagamento!')
                
                try:
                    total = Decimal(str(total)).quantize(Decimal('0.01'))
                except InvalidOperation:
                    logger.warning(f'request_id={g.request_id} | '\
                                   'operação monetária inválida.')
                    raise BadRequest('Erro de operação monetária!')

                cursor.execute(
                    'SELECT id FROM passageiros WHERE id = %s',
                    (id_passageiro,))
                
                if not cursor.fetchone():
                    logger.warning(
                        f"request_id={g.request_id} | "\
                        f"passageiro id={id_passageiro} não encontrado.")
                    raise NotFound('Passageiro não encontrado!')
                
                cursor.execute(
                    'SELECT id FROM motoristas WHERE id = %s', 
                    (id_motorista,))
                
                if not cursor.fetchone():
                    logger.warning(
                        f'request_id={g.request_id} | '\
                        f'Motorista id={id_motorista} não encontrado.')
                    raise NotFound('Motorista não encontrado!')
                
                cursor.execute(
                    "SELECT nome_recebedor, chave_pix, status" \
                    "   FROM chave_pix_motorista" \
                    "   WHERE id_motorista = %s", 
                    (id_motorista,))
                
                chave_pix_moto = cursor.fetchone()

                if not chave_pix_moto:
                    logger.warning(
                        f'request_id={g.request_id} | '\
                        f'chave PIX de motorista id={id_motorista} não encontrada.')
                    raise NotFound('Chave PIX de motorista não encontrada!')
                
                nome_recebedor, chave_pix, status = chave_pix_moto

                if status == 'removida':
                    logger.warning(
                        f'request_id={g.request_id} | '\
                        f'chave PIX de motorista id={id_motorista} foi removida.')
                    raise Conflict('Chave PIX de motorista foi removida!')
                
                idempotency_key = (request.headers.get('Idempotency-Key'))
                if not idempotency_key:
                    logger.warning(
                        f'request_id={g.request_id} | '\
                        f'Idempotency-key é obrigatório.')
                    raise BadRequest(
                        'Idempotency-key é obrigatório. Gere um UUID e envie no header!')

                try:
                    uuid.UUID(idempotency_key)
                except ValueError:
                    logger.warning(f'request_id={g.request_id} | '\
                                   f'Idempotency-Key inválida.')
                    raise BadRequest('Idempotency-Key inválida. Use o formato UUID v4!')

                cursor.execute('''
                    SELECT id, qr_code_payload FROM pagamentos_pix
                        WHERE idempotency_key = %s FOR UPDATE''', 
                        (idempotency_key,))
                
                existente = cursor.fetchone()
                if existente:
                    logger.info(
                        f'request_id={g.request_id} | '\
                        f'pagamentos PIX idempotency replay detectado.')
                    return jsonify({
                        'id': existente[0],
                        'QR Code': existente[1]
                    }), 200
                
                txid = ''.join(
                    random.choices(string.ascii_uppercase + string.digits, k=26)
                )
                qr_code_payload = gerar_qr_pix(
                    chave_pix=chave_pix,
                    valor=total,
                    txid=txid,
                    nome=nome_recebedor
                )
                expira_em = datetime.now(timezone.utc) + timedelta(minutes=30)
                
                cursor.execute('''
                    INSERT INTO pagamentos_pix
                        (id_viagem, id_passageiro, txid, idempotency_key, valor,
                        qr_code_payload, status, liquidado_em, expirado_em, expira_em)
                        VALUES (%s, %s, %s, %s, %s, %s, 'pendente', NULL, NULL, %s)''', 
                        (dados['id_viagem'], id_passageiro, txid,
                         idempotency_key, total, qr_code_payload, expira_em))
                
                novo_id = cursor.lastrowid

                vencimento = expira_em

                cursor.execute('''
                INSERT INTO movimentacoes_financeiras
                    (id_pagamento_pix, id_motorista, tipo, origem, status, valor,
                     impacto_saldo, descricao, tipo_referencia,
                     liquidado_em, data_vencimento) 
                     VALUES 
                    (%s, %s, 'credito', 'pix', 'pendente', %s, 'bloqueado',
                    'Pagamento de viagem via PIX', 'viagem', NULL, %s)''',
                    (novo_id, id_motorista, total, vencimento))

                cursor.execute('COMMIT')

                logger.info(
                    f'request_id={g.request_id} | '\
                    f'pagamento PIX criado id={novo_id}.')
                return jsonify({
                    'mensagem': 'Pagamento PIX gerado!',
                    'id': novo_id,
                    'pix_copia_e_cola': qr_code_payload,
                    'qr_code_url': f'/pagamentos/pix/{novo_id}/qrcode'}), 201
            
            except Exception:
                cursor.execute('ROLLBACK')
                raise

    except (BadRequest, Conflict, NotFound) as erro:
        logger.warning(
            f'request_id={g.request_id} | erro de validação: {erro.description}')
        return jsonify({'erro': erro.description}), erro.code
    
    except Exception as erro:
        logger.error(
            f'request_id={g.request_id} | erro inesperado '\
            f'ao criar pagamento PIX: {str(erro)}')
        return jsonify({'erro': 'Erro inesperado ao criar pagamento PIX!'}), 500


@app4.route('/admin/pagamentos/pix/<int:id_pagamento_pix>/confirmar', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def confirmar_pagamento_pix_admin(id_pagamento_pix):
    try:
        logger.info(
            f'request_id={g.request_id} | '\
            f'confirmando pagamento PIX id={id_pagamento_pix}...')

        with conexao() as cursor:
            try:
                cursor.execute('START TRANSACTION')

                cursor.execute('''
                    SELECT p.status, p.id_viagem, v.status
                        FROM pagamentos_pix p INNER JOIN viagens v
                        ON v.id = p.id_viagem WHERE p.id = %s FOR UPDATE''',
                        (id_pagamento_pix,))
                
                pagamento = cursor.fetchone()

                if not pagamento:
                    logger.warning(f'request_id={g.request_id} | '\
                                   f'pagamento PIX id={id_pagamento_pix} não encontrado.')
                    raise NotFound('Pagamento PIX não encontrado!')
                
                status_pagamento_pix, id_viagem, status_viagem = pagamento
                
                if status_pagamento_pix != 'pendente':
                    logger.warning(f'request_id={g.request_id} | '\
                                   f'pagamento PIX id={id_pagamento_pix} não está pendente.')
                    raise Conflict('Pagamento PIX não está pendente!')
                
                if status_viagem != 'aguardando_pagamento':
                    logger.warning(
                        f'request_id={g.request_id} | '\
                        f'viagem id={id_viagem} não está aguardando pagamento.')
                    raise Conflict('Viagem não está aguardando pagamento!')
                
                cursor.execute(
                    "SELECT id FROM movimentacoes_financeiras" \
                    "   WHERE id_pagamento_pix = %s" \
                    "   AND status = 'confirmada' FOR UPDATE",
                       (id_pagamento_pix,))
                
                if cursor.fetchone():
                    logger.warning(f'request_id={g.request_id} | '\
                                   f'pagamento PIX id={id_pagamento_pix} já foi confirmado.')
                    raise Conflict('Pagamento PIX já foi confirmado!')
                
                cursor.execute(
                    "UPDATE pagamentos_pix SET status = 'confirmado'," \
                    "   liquidado_em = NOW() WHERE id = %s"
                    "   AND status = 'pendente'",
                        (id_pagamento_pix,))
                
                cursor.execute(
                    "UPDATE movimentacoes_financeiras SET status = 'confirmada'," \
                    "   impacto_saldo = 'disponivel', liquidado_em = NOW()" \
                    "   WHERE id_pagamento_pix = %s AND status = 'pendente'"
                    "   AND data_vencimento >= NOW()",
                        (id_pagamento_pix,))
                
                cursor.execute(
                    "UPDATE viagens SET status = 'finalizada'" \
                    "   WHERE id = %s AND status = 'aguardando_pagamento'",
                        (id_viagem,))
                
                cursor.execute('COMMIT')
                
                logger.info(f'request_id={g.request_id} | EVENT=PIX_CONFIRMED '\
                            f'viagem={id_viagem} id_pagamento_pix={id_pagamento_pix}.')
                return '', 204
        
            except Exception:
                cursor.execute('ROLLBACK')
                raise

    except (NotFound, Conflict) as erro:
        logger.warning(f'request_id={g.request_id} | '\
                       f'erro de válidação de dados: {erro.description}')
        return jsonify({'erro': erro.description}), erro.code
    
    except Exception as erro:
        logger.error(f'request_id={g.request_id} | '\
                     f'erro inesperado ao confirmar pagamento PIX: {str(erro)}')
        return jsonify({'erro': 'Erro inesperado ao confirmar pagamento PIX!'}), 500
    

@app4.route('/admin/pagamentos/pix/<int:id_pagamento_pix>/expirar', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def expirar_pagamento_pix_admin(id_pagamento_pix):
    try:
        logger.info(f'request_id={g.request_id} | admin solicitando '\
                    f'expiração do pagamento PIX id={id_pagamento_pix}')
        
        with conexao() as cursor:
            try:
                cursor.execute('START TRANSACTION')

                cursor.execute(
                    'SELECT status FROM pagamentos_pix' \
                    '   WHERE id = %s FOR UPDATE',
                       (id_pagamento_pix,))
                
                pagamento = cursor.fetchone()

                if not pagamento:
                    logger.warning(f'request_id={g.request_id} | '\
                                f'pagamento PIX id={id_pagamento_pix} não encontrado.')
                    raise NotFound('Pagamento PIX não encontrado!')
                
                status = pagamento[0]

                if status != 'pendente':
                    logger.warning(
                        f'request_id={g.request_id} | tentativa de expirar pagamento '\
                        f'não pendente | id_pagamento_pix={id_pagamento_pix} | '\
                        f'status_atual={status}.')
                    raise Conflict(
                        'Apenas pagamentos com status PENDENTE podem ser expirados!')

                cursor.execute(
                    "UPDATE pagamentos_pix SET status = 'expirado'," \
                    "   expirado_em = NOW() WHERE id = %s",
                      (id_pagamento_pix,))
                
                cursor.execute(
                    "UPDATE movimentacoes_financeiras SET status = 'expirada'" \
                    "   WHERE id_pagamento_pix = %s AND status = 'pendente'",
                        (id_pagamento_pix,))
                
                cursor.execute('COMMIT')

            except Exception:
                cursor.execute('ROLLBACK')
                raise

            logger.info(f'request_id={g.request_id} | '\
                        f'pagamento PIX id={id_pagamento_pix} expirado.')
            return '', 204
        
    except (NotFound, Conflict) as erro:
        logger.warning(f'request_id={g.request_id} | '\
                       f'erro de válidação de dados: {erro.description}')
        return jsonify({'erro': erro.description}), erro.code
        
    except Exception as erro:
        logger.error(f'request_id={g.request_id} | '\
                     f'erro inesperado ao expirar pagamento PIX: {str(erro)}')
        return jsonify({'erro': 'Erro inesperado ao expirar pagamento PIX!'}), 500
    

register_erro_handlers(app4)
            

def start_api(app, port):
    app.run(debug=True, port=port, use_reloader=False)


def main():
    apis = [(app1, 5001),
            (app2, 5002),
            (app3, 5003),
            (app4, 5004)]
        

    for app, port in apis:
        threading.Thread(target=start_api,
                        args=(app, port),
                        daemon=True).start()

    input('APIs rodando. Pressione ENTER para sair.\n')
    
if __name__ == '__main__':
    main()
