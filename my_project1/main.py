from flask import Flask, jsonify, request, g
from contextlib import closing, contextmanager
from app.error import (tratamento_erro_mysql,
                         register_erro_handlers)
from app.log import get_logger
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
from app.request_tracing import init_request_tracing
from decimal import Decimal, InvalidOperation
from datetime import datetime, timezone, timedelta
import threading
import bcrypt
import re
import mysql.connector
import string
import random
import math
import uuid


logger = get_logger(__name__)


app1 = Flask('API1')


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
                usuario VARCHAR(100) NOT NULL,
                senha_hash VARCHAR(255) NOT NULL,
                role ENUM('admin', 'passageiro', 'motorista') NOT NULL,
                ativo BOOLEAN DEFAULT TRUE,
                criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                
                UNIQUE KEY uk_usuario (usuario)
            ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
        ''')
    
    cursor.execute("SHOW INDEX FROM usuarios WHERE Key_name = 'idx_usuario_ativo_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_usuario_data ON usuarios(ativo, criado_em DESC)')
    
    
    cursor.execute('''
            CREATE TABLE IF NOT EXISTS refresh_tokens (
                id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
                id_usuario INT UNSIGNED NOT NULL,
                hash_token CHAR(64) NOT NULL,
                expira_em DATETIME NOT NULL,
                revogado BOOLEAN DEFAULT FALSE,
                criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT fk_refresh_usuario
                   FOREIGN KEY (id_usuario)
                   REFERENCES usuarios(id)
                   ON DELETE RESTRICT
                   ON UPDATE RESTRICT,
                
                UNIQUE KEY uk_usuario (id_usuario)
                UNIQUE KEY uk_refresh_token (hash_token)
            ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
        ''')

    cursor.execute(
        "SHOW INDEX FROM refresh_tokens WHERE Key_name = 'idx_refresh_token'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_refresh_token ON ' \
            'refresh_tokens(hash_token, revogado, expira_em)')

    cursor.execute(
        "SHOW INDEX FROM refresh_tokens WHERE Key_name = 'idx_refresh_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_refresh_data ON refresh_tokens(criado_em DESC)')


    cursor.execute('''
            CREATE TABLE IF NOT EXISTS passageiros (
                id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
                nome VARCHAR(100) NOT NULL CHECK(LENGTH(TRIM(nome)) > 0),
                cpf CHAR(11) NOT NULL CHECK(LENGTH(TRIM(cpf)) = 11),
                telefone VARCHAR(11) NOT NULL CHECK(LENGTH(TRIM(telefone)) IN (10, 11)),
                status ENUM('ativo', 'bloqueado') NOT NULL DEFAULT 'ativo',
                criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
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
        CREATE TABLE IF NOT EXISTS chave_pix_motorista (
            id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_motorista INT UNSIGNED NOT NULL,
            tipo_chave ENUM('cpf', 'cnpj', 'email', 'telefone', 'aleatoria') NOT NULL,
            chave_pix VARCHAR(140) NOT NULL,
            nome_recebedor VARCHAR(100) NOT NULL,
            status ENUM('ativa', 'inativa') NOT NULL DEFAULT 'ativa',
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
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
        CREATE TABLE IF NOT EXISTS status_empresas (
            id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(43) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            nome VARCHAR(100) NOT NULL,
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            descricao TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            UNIQUE KEY uk_status_empresa_ordem (ordem_fluxo),
            UNIQUE KEY uk_status_empresas_codigo (codigo)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS niveis_risco_empresas (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            peso_risco SMALLINT UNSIGNED NOT NULL
                COMMENT 'Quanto isso impacta no score',
            gera_bloqueio_transacoes BOOLEAN NOT NULL DEFAULT FALSE,
            gera_bloqueio_saques BOOLEAN NOT NULL DEFAULT FALSE,
            exige_analise_manual BOOLEAN NOT NULL DEFAULT FALSE,
            cor_dashboard VARCHAR(30) NOT NULL
                COMMENT 'Ex: blue, green, yellow, orange, red',
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            descricao TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_nivel_ordem (ordem_fluxo),
            UNIQUE KEY uk_nivel_ativo (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS status_documentacao_empresas (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            permite_transacionar BOOLEAN NOT NULL DEFAULT FALSE,
            exige_analise_manual BOOLEAN NOT NULL DEFAULT FALSE,
            bloqueia_saques BOOLEAN NOT NULL DEFAULT TRUE,
            descricao TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_doc_ordem (ordem_fluxo),
            UNIQUE KEY uk_doc_codigo (codigo)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_operacao_policy (
            id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            nivel_operacional TINYINT UNSIGNED NOT NULL,
            permite_transacionar BOOLEAN NOT NULL DEFAULT TRUE,
            permite_saque BOOLEAN NOT NULL DEFAULT TRUE,
            permite_antecipacao BOOLEAN NOT NULL DEFAULT TRUE,
            limite_transacional_diario INT UNSIGNED NULL,
            limite_saque_diario INT UNSIGNED NULL,
            limite_por_transacao INT UNSIGNED NULL,
            antifraude_reforcado BOOLEAN NOT NULL DEFAULT FALSE,
            monitoramento_ativo BOOLEAN NOT NULL DEFAULT TRUE,
            exige_kyc_reforco BOOLEAN NOT NULL DEFAULT FALSE,
            exige_aprovacao_manual BOOLEAN NOT NULL DEFAULT FALSE,
            atraso_repasse_manual TINYINT UNSIGNED NULL
                COMMENT 'Ex: antifraude pode segurar repasses',
            permite_novos_clientes BOOLEAN NOT NULL DEFAULT TRUE,
            versao SMALLINT UNSIGNED NOT NULL DEFAULT 1,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            descricao TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

            UNIQUE KEY uk_policy_ordem (ordem_fluxo),
            UNIQUE KEY uk_policy_ativa (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas (
            id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_status_empresa SMALLINT UNSIGNED NOT NULL,
            id_status_documentacao TINYINT UNSIGNED NOT NULL,
            id_operacao_policy SMALLINT UNSIGNED NOT NULL,
            nome_social VARCHAR(255) NOT NULL,
            razao_social VARCHAR(255) NOT NULL,
            cnpj CHAR(14) NOT NULL CHECK(LENGTH(TRIM(cnpj)) = 14),
            email_financeiro VARCHAR(150) NOT NULL
                CHECK(email_financeiro REGEXP '^[^@]+@[^@]+\.[^@]+$'),
            telefone VARCHAR(20) NOT NULL,
            rua VARCHAR(150) NOT NULL,
            numero VARCHAR(20) NOT NULL,
            bairro VARCHAR(100) NOT NULL,
            cidade VARCHAR(100) NOT NULL,
            estado CHAR(2) NOT NULL CHECK(LENGTH(TRIM(estado)) = 2),
            cep CHAR(8) NOT NULL CHECK(LENGTH(TRIM(cep)) = 8),
            taxa_plataforma_padrao DECIMAL(4, 2) NOT NULL
                CHECK(taxa_plataforma_padrao >= 30),
            dias_repasse TINYINT UNSIGNED NOT NULL
                CHECK(dias_repasse IN (1, 7, 14, 30))
                COMMENT 'Ex: 1, 7, 14, 30 dias',
            versao_score INT UNSIGNED NOT NULL DEFAULT 0,
            risco_bloqueado BOOLEAN NOT NULL DEFAULT TRUE,
            risco_automatico BOOLEAN NOT NULL DEFAULT TRUE,
            split_automatico BOOLEAN NOT NULL DEFAULT TRUE,
            bloqueado BOOLEAN NOT NULL DEFAULT FALSE,
            descricao TEXT NULL,
            risco_atualizado_em DATETIME NULL,
            deletado_em DATETIME NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_empresa_status
                FOREIGN KEY (id_status_empresa)
                REFERENCES status_empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_empresa_status_documentacao
                FOREIGN KEY (id_status_documentacao)
                REFERENCES status_documentacao_empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_empresa_operacao_policy
                FOREIGN KEY (id_operacao_policy)
                REFERENCES empresas_operacao_policy(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
             
            UNIQUE KEY uk_empresa_cnpj (cnpj)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
   
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_empresa_data ON empresas(criado_em DESC)')
            
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_empresa_operacional' \
        ' ON empresas(id_status_empresa, id_status_documentacao)')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_empresa_cnpj_status' \
        ' ON empresas(cnpj, id_status_empresa)')
        
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_empresa_cnpj_ativo' \
        ' ON empresas(cnpj, deletado_em)')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_payload (
            id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_empresa INT UNSIGNED NOT NULL,
            metadata JSON NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_payload_empresa
                FOREIGN KEY (id_empresa)
                REFERENCES empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
        
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_payload_empresa_data' \
        ' ON empresas_payload(id_empresa, criado_em DESC)')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS origem_risco (
            id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            nome VARCHAR(100) NOT NULL,
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            descricao TEXT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  
            UNIQUE KEY uk_origem_risco_ordem (ordem_fluxo),
            UNIQUE KEY uk_origem_risco_codigo (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS tipos_motor (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            nome VARCHAR(100) NOT NULL,
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            descricao TEXT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_motor_ordem (ordem_fluxo),
            UNIQUE KEY uk_motor_ativo (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS versoes_mecanismo_risco (
            id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_motor TINYINT UNSIGNED NOT NULL,
            versao VARCHAR(20) NOT NULL
                COMMENT 'Ex: 1.0.0, 2.1.3',
            nome VARCHAR(100) NOT NULL
                COMMENT 'Nome interno da versão',
            descricao TEXT NULL,
            algoritmo_hash CHAR(64) NOT NULL
                COMMENT 'Hash do código do motor / modelo',
            exige_reprocessando BOOLEAN NOT NULL DEFAULT FALSE
                COMMENT 'Se TRUE, recomenda recalcular scores antigos',
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            ativado_em DATETIME NULL,
            desativado_em DATETIME NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_versao_motor
                FOREIGN KEY (id_motor)
                REFERENCES tipos_motor(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT chk_versao_ativa
                CHECK(
                   (ativo = TRUE AND ativado_em IS NOT NULL)
                
                OR (ativo = FALSE AND desativado_em IS NOT NULL)
            ),
            
            UNIQUE KEY uk_versao (versao, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_versao_ativa ON versoes_mecanismo_risco(ativo)')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_risco (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_empresa INT UNSIGNED NOT NULL,
            id_nivel_risco TINYINT UNSIGNED NOT NULL,
            id_origem_risco SMALLINT UNSIGNED NOT NULL,
            id_versao SMALLINT UNSIGNED NOT NULL,
            score SMALLINT UNSIGNED NOT NULL
                CHECK(score BETWEEN 0 AND 1000)
                COMMENT '0-1000 ou modelo interno',
            score_calculado BOOLEAN NOT NULL DEFAULT TRUE,
            motivo VARCHAR(255) NOT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            analisado_por VARCHAR(100) NULL,
            descricao TEXT NULL,
            revisao_em DATETIME NULL,
            revogado_em DATETIME NULL,
            detectado_em DATETIME NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_risco_empresa
                FOREIGN KEY (id_empresa)
                REFERENCES empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_nivel_risco_empresa
                FOREIGN KEY (id_nivel_risco)
                REFERENCES niveis_risco_empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_origem_risco_empresa
                FOREIGN KEY (id_origem_risco)
                REFERENCES origem_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_risco_versao
                FOREIGN KEY (id_versao)
                REFERENCES versoes_mecanismo_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT chk_risco_revisao
                CHECK (
                   (analisado_por IS NULL AND revisao_em IS NULL)
                   OR
                   (analisado_por IS NOT NULL AND revisao_em IS NOT NULL)
            ),
                   
            CONSTRAINT chk_risco_revogado
                CHECK(
                   (ativo = TRUE AND revogado_em IS NULL)
                   OR
                   (ativo = FALSE AND revogado_em IS NOT NULL)
                ),
            
            UNIQUE KEY uk_risco_empresa_ativa (id_empresa, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_nivel_risco_empresa' \
        ' ON empresas_risco(id_nivel_risco)')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_risco_empresa_ativo' \
        ' ON empresas_risco(id_empresa, ativo)')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS tipos_eventos_risco (
            id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            nome VARCHAR(100) NOT NULL,
            descricao TEXT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_tipo_evento_ordem (ordem_fluxo),
            UNIQUE KEY uk_tipo_evento_ativo (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_risco_eventos (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_empresa INT UNSIGNED NOT NULL,
            id_risco BIGINT UNSIGNED NULL,
            id_nivel_risco TINYINT UNSIGNED NOT NULL,
            id_origem_risco SMALLINT UNSIGNED NOT NULL,
            id_tipo_evento SMALLINT UNSIGNED NOT NULL,
            pontos_risco INT NULL COMMENT 'quanto somou no score',
            correlation_id BINARY(16) NOT NULL
                DEFAULT (UUID_TO_BIN(UUID(), TRUE)),
            automatico BOOLEAN NOT NULL DEFAULT TRUE,
            descricao TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_risco_eventos_empresa
                FOREIGN KEY (id_empresa)
                REFERENCES empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
        
            CONSTRAINT fk_risco_eventos
                FOREIGN KEY (id_risco)
                REFERENCES empresas_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_nivel_risco_eventos
                FOREIGN KEY (id_nivel_risco)
                REFERENCES niveis_risco_empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_risco_eventos_origem
                FOREIGN KEY (id_origem_risco)
                REFERENCES origem_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_risco_eventos_tipo
                FOREIGN KEY (id_tipo_evento)
                REFERENCES tipos_eventos_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
                
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_nivel_risco_eventos' \
        ' ON empresas_risco_eventos(id_nivel_risco)')
        
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_risco_eventos' \
        ' ON empresas_risco_eventos(id_risco)')
        
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_risco_eventos_correlation' \
        ' ON empresas_risco_eventos(correlation_id)')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_risco_eventos_empresa_data' \
        ' ON empresas_risco_eventos(id_empresa, criado_em DESC)')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_risco_eventos_payload (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_evento BIGINT UNSIGNED NOT NULL,
            metadata JSON NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

            CONSTRAINT fk_evento_payload
                FOREIGN KEY (id_evento)
                REFERENCES empresas_risco_eventos(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE  = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_evento_payload_data' \
        ' ON empresas_risco_eventos_payload(id_evento, criado_em DESC)')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_documentacao (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_empresa INT UNSIGNED NOT NULL,
            id_status_documentacao TINYINT UNSIGNED NOT NULL,
            analisado_por VARCHAR(100) NOT NULL,
            motivo VARCHAR(255) NOT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS (
                   CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            revogado_em DATETIME NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_doc_empresa
                FOREIGN KEY (id_empresa)
                REFERENCES empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_doc_status
                FOREIGN KEY (id_status_documentacao)
                REFERENCES status_documentacao_empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_doc_revogado
                CHECK(
                   (ativo = TRUE AND revogado_em IS NULL)

                OR (ativo = FALSE AND revogado_em IS NOT NULL)
            ),
                   
            UNIQUE KEY uk_doc_empresa_ativa (id_empresa, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_doc_empresa_ativa' \
        ' ON empresas_documentacao(id_empresa, ativo)')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_documentacao_payload (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_documentacao BIGINT UNSIGNED NOT NULL,
            metadata JSON NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

            CONSTRAINT fk_doc_payload
                FOREIGN KEY (id_documentacao)
                REFERENCES empresas_documentacao(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE  = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_doc_payload_data' \
        ' ON empresas_documentacao_payload(id_documentacao, criado_em DESC)')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_operacao_policy_historico (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_empresa INT UNSIGNED NOT NULL,
            id_policy SMALLINT UNSIGNED NOT NULL,
            id_origem_risco SMALLINT UNSIGNED NOT NULL,
            alterado_por VARCHAR(40) NULL,
                COMMENT 'admin, antifraude, sistema',
            motivo VARCHAR(255) NOT NULL,
            correlation_id BINARY(16) NOT NULL
                DEFAULT (UUID_TO_BIN(UUID(), TRUE)),
            descricao TEXT NULL,
            vigente_de DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
            vigente_ate DATETIME NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_policy_historico_empresa
                FOREIGN KEY (id_empresa)
                REFERENCES empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
        
            CONSTRAINT fk_historico_policy
                FOREIGN KEY (id_policy)
                REFERENCES empresas_operacao_policy(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_policy_historico_origem
                FOREIGN KEY (id_origem_risco)
                REFERENCES origem_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
                
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_policy_historico_empresa_data' \
        ' ON empresas_operacao_policy_historico(id_empresa, criado_em DESC)')
        
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_policy_historico_correlation' \
        ' ON empresas_operacao_policy_historico(correlation_id)')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_operacao_policy_historico_payload (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_policy_historico BIGINT UNSIGNED NOT NULL,
            policy_snapshot JSON NOT NULL,
            metadata JSON NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_historico_policy_payload
                FOREIGN KEY (id_policy_historico)
                REFERENCES empresas_operacao_policy_historico(id)
                ON DELETE RESTRICT ON UPDATE CASCADE

        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_historico_policy_payload_data' \
        ' ON empresas_operacao_policy_historico_payload'
        ' (id_policy_historico, criado_em DESC)')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS tipos_score (
            id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL 
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            nome VARCHAR(100) NOT NULL,
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            descricao TEXT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_tipo_score_ordem (ordem_fluxo),
            UNIQUE KEY uk_tipo_score_codigo (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS tipos_movimentacao_score (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL 
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            descricao TEXT NULL,
            afeta_score BOOLEAN NOT NULL DEFAULT FALSE,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_mov_score_ordem (ordem_fluxo),
            UNIQUE KEY uk_mov_score_codigo (codigo)  
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_score_ledger (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_empresa INT UNSIGNED NOT NULL,
            id_origem SMALLINT UNSIGNED NOT NULL,
            id_evento BIGINT UNSIGNED NULL,
            id_regra INT UNSIGNED NULL,
            id_tipo_score INT UNSIGNED NOT NULL,
            id_mov_score TINYINT UNSIGNED NOT NULL,
            score_anterior SMALLINT UNSIGNED NOT NULL
                CHECK(score_anterior BETWEEN 0 AND 1000),
            score_novo SMALLINT UNSIGNED NOT NULL
                CHECK(score_novo BETWEEN 0 AND 1000),
            variacao SMALLINT NOT NULL
                COMMENT 'Pode ser negativa ou positiva',
            motivo VARCHAR(255) NOT NULL
                COMMENT 'Ex: chargeback acima do limite',
            versao_modelo VARCHAR(40) NULL,
            correlation_id BINARY(16) NOT NULL 
                DEFAULT (UUID_TO_BIN(UUID(), TRUE)),
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_score_ledger_empresa
                FOREIGN KEY (id_empresa)
                REFERENCES empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                
            CONSTRAINT fk_score_ledger_origem
                FOREIGN KEY (id_origem)
                REFERENCES origem_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                
            CONSTRAINT fk_score_ledger_evento
                FOREIGN KEY (id_evento)
                REFERENCES empresas_risco_eventos(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_score_ledger_regra
                FOREIGN KEY (id_regra)
                REFERENCES regras_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_score_ledger
                FOREIGN KEY (id_tipo_score)
                REFERENCES tipos_score(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_mov_score_ledger
                FOREIGN KEY (id_mov_score)
                REFERENCES tipos_movimentacao_score(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
            
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_score_ledger_correlation_id' \
        ' ON empresas_score_ledger(correlation_id)')
        
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_score_ledger_empresa_origem' \
        ' ON empresas_score_ledger(id_empresa, id_origem)')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_score_ledger_empresa_data' \
        ' ON empresas_score_ledger(id_empresa, criado_em DESC)')
        
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_empresa_score_novo' \
        ' ON empresas_score_ledger(id_empresa, score_novo)')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_score_ledger_payload (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_score BIGINT UNSIGNED NOT NULL,
            metadata JSON NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_score_payload
                FOREIGN KEY (id_score)
                REFERENCES empresas_score_ledger(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
            
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_score_payload_data' \
        ' ON empresas_score_ledger_payload(id_score, criado_em DESC)')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_score_snapshot (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_empresa INT UNSIGNED NOT NULL,
            id_nivel_risco TINYINT UNSIGNED NOT NULL,
            id_status_empresa SMALLINT UNSIGNED NOT NULL,
            id_policy SMALLINT UNSIGNED NOT NULL,
            score SMALLINT UNSIGNED NOT NULL
                CHECK(score BETWEEN 0 AND 1000),
            quantidade_eventos_24h INT UNSIGNED NOT NULL DEFAULT 0,
            variacao_24h SMALLINT UNSIGNED NOT NULL DEFAULT 0,
            data_snapshot DATE NOT NULL
                COMMENT 'Data de referência (fechamento)',
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_score_snapshot_empresa
                FOREIGN KEY (id_empresa)
                REFERENCES empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
        
            CONSTRAINT fk_score_snapshot_nivel
                FOREIGN KEY (id_nivel_risco)
                REFERENCES niveis_risco_empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_score_snapshot_status
                FOREIGN KEY (id_status_empresa)
                REFERENCES status_empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                
            CONSTRAINT fk_score_snapshot_policy
                FOREIGN KEY (id_policy)
                REFERENCES empresas_operacao_policy(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            UNIQUE KEY uk_score_snapshot_empresa_data (id_empresa, data_snapshot)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci
          PARTITION BY RANGE COLUMNS(data_snapshot) (
            PARTITION p2026_03 VALUES LESS THAN ('2026-03-01'),
            PARTITION p2026_04 VALUES LESS THAN ('2026-04-01')
        );
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_score_snapshot_empresa_data' \
        ' ON empresas_score_snapshot(id_empresa, criado_em DESC)')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_score_snapshot_data_risco' \
        ' ON empresas_score_snapshot(data_snapshot, id_nivel_risco)')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS segmentos_risco (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            descricao TEXT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_segmento_ordem (ordem_fluxo),
            UNIQUE KEY uk_segmento_codigo_ativo (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS distribuicao_risco_diario (
            id_nivel_risco TINYINT UNSIGNED NOT NULL,
            id_segmento TINYINT UNSIGNED NOT NULL,
            data_referencia DATE NOT NULL
                COMMENT 'Dia do snapshot',
            quantidade_usuarios INT UNSIGNED NOT NULL
                COMMENT 'Qtd de usuários nessa rota',
            percentual_base DECIMAL(5, 2) NOT NULL
                COMMENT 'Ex: 2.35 da base',
            score_min SMALLINT UNSIGNED NOT NULL
                CHECK(score_min BETWEEN 0 AND 1000),
            score_max SMALLINT UNSIGNED NOT NULL
                CHECK(score_max BETWEEN 0 AND 1000),
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_diario_nivel
                FOREIGN KEY (id_nivel_risco)
                REFERENCES niveis_risco_empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_diario_segmento
                FOREIGN KEY (id_segmento)
                REFERENCES segmentos_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,

            CONSTRAINT pk_diario_nivel_data
                PRIMARY KEY (id_nivel_risco, data_referencia),
                   
            CONSTRAINT chk_diario_score_max_min
                CHECK(score_max >= score_min)
            
        ) 
        ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci
        PARTITION BY RANGE COLUMNS (data_referencia) (
            PARTITION p2026_03 VALUES LESS THAN ('2026-03-01'),
            PARTITION p2026_04 VALUES LESS THAN ('2026-04-01'),
            PARTITION pmax VALUES LESS THAN (MAXVALUE)
        );
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS distribuicao_risco_hora (
            id_nivel_risco TINYINT UNSIGNED NOT NULL,
            id_segmento TINYINT UNSIGNED NOT NULL,
            data_hora DATETIME NOT NULL
                COMMENT 'Hora exata snapshot (truncate para hora cheia)',
            quantidade_usuarios INT UNSIGNED NOT NULL,
            percentual_base DECIMAL(5, 2) NOT NULL,
            score_min SMALLINT UNSIGNED NOT NULL
                CHECK(score_min BETWEEN 0 AND 1000),
            score_max SMALLINT UNSIGNED NOT NULL
                CHECK(score_max BETWEEN 0 AND 1000),
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_hora_nivel
                FOREIGN KEY (id_nivel_risco)
                REFERENCES niveis_risco_empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_hora_segmento
                FOREIGN KEY (id_segmento)
                REFERENCES segmentos_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,

            CONSTRAINT pk_nivel_data_hora
                PRIMARY KEY (id_nivel_risco, data_hora)
            
        )
        ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci
        PARTITION BY RANGE COLUMNS(data_hora) (
            PARTITION p2026_03_14_00 VALUES LESS THAN ('2026-03-01 14:00:00'),
            PARTITION p2026_04_14_00 VALUES LESS THAN ('2026-04-01 14:00:00'),
            PARTITION pmax VALUES LESS THAN (MAXVALUE)
        );
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_segmentos (
            id_empresa INT UNSIGNED NOT NULL,
            id_segmento TINYINT UNSIGNED NOT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_por VARCHAR(100) NOT NULL,
            descricao TEXT NULL,
            desativado_em DATETIME NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_segmento_empresa
                FOREIGN KEY (id_empresa)
                REFERENCES empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_empresa_segmento
                FOREIGN KEY (id_segmento)
                REFERENCES segmentos_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,

            CONSTRAINT pk_empresa_segmento
                PRIMARY KEY (id_empresa, id_segmento)

        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_segmento_empresa_ativo' \
        ' ON empresas_segmentos(id_empresa, ativo)')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_empresa_segmento_ativo' \
        ' ON empresas_segmentos(id_segmento, ativo)')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_segmento_empresa' \
        ' ON empresas_segmentos(id_segmento, id_empresa)')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS tipos_decisao_risco (
            id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            nome VARCHAR(100) NOT NULL,
            descricao TEXT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_tipo_decisao_ordem (ordem_fluxo),
            UNIQUE KEY uk_tipo_decisao_ativa (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_decisoes_risco (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_empresa INT UNSIGNED NOT NULL,
            id_risco BIGINT UNSIGNED NULL,
            id_policy SMALLINT UNSIGNED NOT NULL,
            id_tipo_decisao SMALLINT UNSIGNED NOT NULL,
            id_versao SMALLINT UNSIGNED NOT NULL,
            latencia_decisao_motor_ms SMALLINT UNSIGNED NOT NULL,
            score_final SMALLINT UNSIGNED NOT NULL
                CHECK(score_final BETWEEN 0 AND 1000),
            motivo VARCHAR(255) NOT NULL
                COMMENT 'Ex: score_alto, chargeback_rate, regra_x',
            versao_engine VARCHAR(30) NULL,
            automatico BOOLEAN NOT NULL DEFAULT TRUE,
            decidido_por VARCHAR(100) NULL
                COMMENT 'admin, antifraude, sistema',
            correlation_id BINARY(16) NOT NULL
                DEFAULT (UUID_TO_BIN(UUID(), TRUE)),
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_decisao_empresa
                FOREIGN KEY (id_empresa)
                REFERENCES empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                
            CONSTRAINT fk_decisao_risco
                FOREIGN KEY (id_risco)
                REFERENCES empresas_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                
            CONSTRAINT fk_decisao_policy
                FOREIGN KEY (id_policy)
                REFERENCES empresas_operacao_policy(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_tipo_decisao
                FOREIGN KEY (id_tipo_decisao)
                REFERENCES tipos_decisao_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_versao_decisao
                FOREIGN KEY (id_versao)
                REFERENCES versoes_mecanismo_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_decisao_manual
                CHECK(
                   (automatico = TRUE AND decidido_por IS NULL)
                
                OR (automatico = FALSE AND decidido_por IS NOT NULL)
            )

        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_decisao_correlation' \
        ' ON empresas_decisoes_risco(correlation_id)')
        
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_decisao_policy' \
        ' ON empresas_decisoes_risco(id_policy)')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_decisao_critica' \
        ' ON empresas_decisoes_risco(id_tipo_decisao, score_final)')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_decisao_empresa_data' \
        ' ON empresas_decisoes_risco(id_empresa, criado_em DESC)')

    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas_decisoes_risco_payload (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_decisao BIGINT UNSIGNED NOT NULL,
            policy_snapshot JSON NOT NULL,
            contexto JSON NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_decisao_payload
                FOREIGN KEY (id_decisao)
                REFERENCES empresas_decisoes_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
                                           
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_decisao_payload_data' \
        ' ON empresas_decisoes_risco_payload(id_decisao, criado_em DESC)')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS acoes_risco (
            id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            nome VARCHAR(100) NOT NULL,
            descricao TEXT NULL,
            bloqueia_transacao BOOLEAN NOT NULL DEFAULT FALSE,
            bloqueia_saque BOOLEAN NOT NULL DEFAULT FALSE,
            exige_kyc BOOLEAN NOT NULL DEFAULT FALSE,
            apenas_monitoramento BOOLEAN NOT NULL DEFAULT FALSE,
            soma_score BOOLEAN NOT NULL DEFAULT FALSE,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_acao_ordem (ordem_fluxo),
            UNIQUE KEY uk_acao_ativa (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS regras_risco (  
            id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_tipo_evento SMALLINT UNSIGNED NOT NULL,
            id_acoes_risco SMALLINT UNSIGNED NOT NULL,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            nome VARCHAR(100) NOT NULL,
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            pontos_risco SMALLINT UNSIGNED NULL
                COMMENT 'Quanto soma no score',
            prioridade TINYINT UNSIGNED NOT NULL
                COMMENT 'Ordem de execução',
            parar_processamento BOOLEAN NOT NULL DEFAULT FALSE,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            versao SMALLINT UNSIGNED NOT NULL DEFAULT 1,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_regra_tipo_evento
                FOREIGN KEY (id_tipo_evento)
                REFERENCES tipos_eventos_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_regra_acoes_risco
                FOREIGN KEY (id_acoes_risco)
                REFERENCES acoes_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            UNIQUE KEY uk_regra_ordem (ordem_fluxo),
            UNIQUE KEY uk_regra_ativa (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_regra_evento_ativo_prioridade' \
        ' ON regras_risco(id_tipo_evento, ativo, prioridade)')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS regras_risco_payload (
            id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_regra INT UNSIGNED NOT NULL,
            condicao JSON NOT NULL
                COMMENT 'Ex: {"chargeback_percentual": {">": 2.5}}',
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_regra_payload
                FOREIGN KEY (id_regra)
                REFERENCES regras_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
        
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_regra_payload_data' \
        ' ON regras_risco_payload(id_regra, criado_em DESC)')

        
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS regras_risco_execucoes (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_empresa INT UNSIGNED NOT NULL,
            id_regra INT UNSIGNED NOT NULL,
            id_evento BIGINT UNSIGNED NOT NULL,
            disparado BOOLEAN NOT NULL,
            score_antes SMALLINT UNSIGNED NULL
                CHECK(score_antes BETWEEN 0 AND 1000),
            score_depois SMALLINT UNSIGNED NULL
                CHECK(score_depois BETWEEN 0 AND 1000),
            correlation_id BINARY(16) NOT NULL
                DEFAULT (UUID_TO_BIN(UUID(), TRUE)),
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_exec_empresa
                FOREIGN KEY (id_empresa)
                REFERENCES empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_exec_regra
                FOREIGN KEY (id_regra)
                REFERENCES regras_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_exec_evento
                FOREIGN KEY (id_evento)
                REFERENCES empresas_risco_eventos(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
                
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_exec_empresa_regra' \
        ' ON regras_risco_execucoes(id_empresa, id_regra)')
        
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_exec_correlation_regra' \
        ' ON regras_risco_execucoes(correlation_id, id_regra)')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_exec_empresa_data' \
        ' ON regras_risco_execucoes(id_empresa, criado_em DESC)')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS regras_risco_execucoes_payload (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_regra_exec BIGINT UNSIGNED NOT NULL,
            contexto JSON NOT NULL
                COMMENT 'snapshot do momento da decisão',
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

            CONSTRAINT fk_regra_exec_payload
                FOREIGN KEY (id_regra_exec) 
                REFERENCES regras_risco_execucoes(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
        
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_regra_exec_payload_data' \
        ' ON regras_risco_execucoes_payload(id_regra_exec, criado_em DESC)')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS niveis_analista (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            descricao VARCHAR(255) NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_nivel_analista_ordem (ordem_fluxo),
            UNIQUE KEY uk_nivel_analista_ativo (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS analistas_risco (
            id MEDIUMINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_nivel_analista TINYINT UNSIGNED NOT NULL,
            nome VARCHAR(120) NOT NULL
                CHECK(LENGTH(TRIM(nome)) > 0),
            email VARCHAR(150) NOT NULL
                CHECK(email REGEXP '^[^@]+@[^@]+\.[^@]+$'),
            telefone VARCHAR(20) NULL,
            pickup_automatico BOOLEAN NOT NULL DEFAULT TRUE,
            ultimo_pickup_em DATETIME NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_analista_nivel
                FOREIGN KEY (id_nivel_analista)
                REFERENCES niveis_analista(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                
            UNIQUE KEY uk_analista_email (email)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS especialidade_analise (
            id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            descricao VARCHAR(255) NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_especialidade_ordem (ordem_fluxo),
            UNIQUE KEY uk_especialidade_ativa (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS analistas_capacidade (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_analista MEDIUMINT UNSIGNED NOT NULL,
            id_especialidade SMALLINT UNSIGNED NOT NULL,
            max_analises_simultaneas TINYINT UNSIGNED NOT NULL
                COMMENT 'Hard limit de análises abertas',
            max_score_sem_supervisao SMALLINT UNSIGNED NULL
                COMMENT 'Score máximo que pode aprovar sozinho',
            nivel_complexidade_max TINYINT UNSIGNED NOT NULL DEFAULT 3
                COMMENT '1 = baixa, 5 = altissima',
            peso_operacional TINYINT UNSIGNED NOT NULL DEFAULT 1
                COMMENT 'Multiplicador na distribuição da fila',
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            descricao TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_capacidade_analista
                FOREIGN KEY (id_analista)
                REFERENCES analistas_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                
            CONSTRAINT fk_capacidade_especialidade
                FOREIGN KEY (id_especialidade)
                REFERENCES especialidade_analise(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                
            UNIQUE KEY uk_capacidade_ativa (
                   id_analista, id_especialidade, ativo_flag
            )
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_capacidade_distribuicao' \
        ' ON analistas_capacidade(ativo_flag, id_especialidade, nivel_complexidade_max)')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS fluxo_analise_risco (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            versao SMALLINT UNSIGNED NOT NULL DEFAULT 1,
            descricao VARCHAR(255) NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            UNIQUE KEY uk_fluxo_ativo (versao, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS status_analise (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_fluxo_analise TINYINT UNSIGNED NOT NULL,
            codigo VARCHAR(30) NOT NULL 
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            descricao VARCHAR(255) NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_status_analise_fluxo
                FOREIGN KEY (id_fluxo_analise)
                REFERENCES fluxo_analise_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            UNIQUE KEY uk_status_analise_ordem (ordem_fluxo),
            UNIQUE KEY uk_status_analise_fluxo (id, id_fluxo_analise)
            UNIQUE KEY uk_status_analise_ativo (id_fluxo_analise, codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS status_analise_transicoes (
            id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_status_origem TINYINT UNSIGNED NOT NULL,
            id_status_destino TINYINT UNSIGNED NOT NULL,
            id_fluxo_analise TINYINT UNSIGNED NOT NULL,
            exige_permissao_especial BOOLEAN NOT NULL DEFAULT FALSE 
                COMMENT 'Ex: só supervisor pode reabrir análise',
            estado_terminal BOOLEAN NOT NULL DEFAULT FALSE,
            descricao VARCHAR(255) NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_transicao_origem
                FOREIGN KEY (id_status_origem)
                REFERENCES status_analise(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,

            CONSTRAINT fk_transicao_destino
                FOREIGN KEY (id_status_destino)
                REFERENCES status_analise(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_transicao_fluxo
                FOREIGN KEY (id_fluxo_analise)
                REFERENCES fluxo_analise_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,

            CONSTRAINT chk_transicao_status_diferente
                CHECK(id_status_origem <> id_status_destino),
                   
            UNIQUE KEY uk_transicao_status (
                   id_status_origem, id_status_destino, id_fluxo_analise
            )
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_transicao_origem' \
        ' ON status_analise_transicoes(id_status_origem)')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS decisoes_analise (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            versao SMALLINT UNSIGNED NOT NULL,
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            permite_transacionar BOOLEAN NOT NULL DEFAULT TRUE,
            bloqueia_empresa BOOLEAN NOT NULL DEFAULT FALSE,
            exige_monitoramento BOOLEAN NOT NULL DEFAULT FALSE,
            estado_terminal BOOLEAN NOT NULL DEFAULT TRUE,
            descricao VARCHAR(255) NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

            UNIQUE KEY uk_decisoes_analise_ordem (versao, ordem_fluxo),
            UNIQUE KEY uk_decisoes_analise_ativa (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS origem_analise (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            descricao VARCHAR(255) NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_origem_analise_ordem (ordem_fluxo),
            UNIQUE KEY uk_origem_analise_ativa (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS analises_manuais_risco (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_empresa INT UNSIGNED NOT NULL,
            id_status_analise TINYINT UNSIGNED NOT NULL,
            id_fluxo_analise TINYINT UNSIGNED NOT NULL,
            id_status_analise_transicao SMALLINT UNSIGNED NOT NULL,
            id_decisao_final TINYINT UNSIGNED NULL,
            id_regra_disparada INT UNSIGNED NULL,
            id_origem_analise TINYINT UNSIGNED NOT NULL,
            versao_fluxo SMALLINT UNSIGNED NOT NULL,
            versao_regra INT UNSIGNED NOT NULL,
            versao_score INT UNSIGNED NOT NULL,
            prioridade TINYINT UNSIGNED NOT NULL
                CHECK(prioridade BETWEEN 1 AND 5)
                COMMENT '1 = critica, 5 = baixa',
            motivo VARCHAR(255) NOT NULL,
            score_no_momento SMALLINT UNSIGNED NOT NULL
                CHECK(score_no_momento BETWEEN 0 AND 1000),
            atribuido_a MEDIUMINT UNSIGNED NULL COMMENT 'id do analista',
            correlation_id BINARY(16) NOT NULL
                DEFAULT (UUID_TO_BIN(UUID(), TRUE)),
            em_analise_por MEDIUMINT UNSIGNED NULL,
            criado_por MEDIUMINT UNSIGNED NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            lock_em DATETIME NULL,
            sla_limite DATETIME NULL,
            iniciado_em DATETIME NULL,
            concluido_em DATETIME NULL,
            encerrado_em DATETIME NULL,
            observacoes TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_analise_empresa
                FOREIGN KEY (id_empresa)
                REFERENCES empresas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_analise_status
                FOREIGN KEY (id_status_analise, id_fluxo_analise)
                REFERENCES status_analise(id, id_fluxo_analise)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_analise_fluxo
                FOREIGN KEY (id_fluxo_analise)
                REFERENCES fluxo_analise_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_analise_status_transicao
                FOREIGN KEY (id_status_analise_transicao)
                REFERENCES status_analise_transicoes(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_analise_decisao_final
                FOREIGN KEY (id_decisao_final)
                REFERENCES decisoes_analise(id)
                ON DELETE SET NULL ON UPDATE CASCADE,
                
            CONSTRAINT fk_analise_regra
                FOREIGN KEY (id_regra_disparada)
                REFERENCES regras_risco(id)
                ON DELETE SET NULL ON UPDATE CASCADE,
                   
            CONSTRAINT fk_analise_origem
                FOREIGN KEY (id_origem_analise)
                REFERENCES origem_analise(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_analise_atribuido
                FOREIGN KEY (atribuido_a)
                REFERENCES analistas_risco(id)
                ON DELETE SET NULL ON UPDATE CASCADE,
                   
            CONSTRAINT fk_analise_lock_analista
                FOREIGN KEY (em_analise_por)
                REFERENCES analistas_risco(id)
                ON DELETE SET NULL ON UPDATE CASCADE,
                   
            CONSTRAINT fk_analise_criado
                FOREIGN KEY (criado_por)
                REFERENCES analistas_risco(id)
                ON DELETE SET NULL ON UPDATE CASCADE,
            
            CONSTRAINT chk_analise_lock
                CHECK(
                   (em_analise_por IS NULL AND lock_em IS NULL)
                OR
                   (em_analise_por IS NOT NULL AND lock_em IS NOT NULL)
            ),
                   
            CONSTRAINT chk_analise_encerrado
                CHECK(
                    (ativo = TRUE AND encerrado_em IS NULL)

                OR  (ativo = FALSE AND encerrado_em IS NOT NULL)
            ),

            UNIQUE KEY uk_analise_risco (id, id_fluxo_analise)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_analise_correlation' \
        ' ON analises_manuais_risco(correlation_id)')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_analise_data' \
        ' ON analises_manuais_risco(criado_em DESC)')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_analise_empresa_data' \
        ' ON analises_manuais_risco(id_empresa, criado_em DESC)')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_analise_lock' \
        ' ON analises_manuais_risco(em_analise_por, lock_em)')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_analise_abertas' \
        ' ON analises_manuais_risco(atribuido_a, concluido_em)')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_analise_fila ON analises_manuais_risco(' \
        'id_status_analise, prioridade, sla_limite, criado_em DESC)')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS analises_manuais_risco_payload (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_analise BIGINT UNSIGNED NOT NULL,
            risco_snapshot JSON NULL,
            decisao_snapshot JSON NULL,
            descricao VARCHAR(255) NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_analise_risco
                FOREIGN KEY (id_analise)
                REFERENCES analises_manuais_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            UNIQUE KEY uk_analise_payload (id_analise)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_analise_payload_data' \
        ' ON analises_manuais_risco_payload(id_analise, criado_em DESC)')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS analises_manuais_status_historico (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_analise BIGINT UNSIGNED NOT NULL,
            id_status_anterior TINYINT UNSIGNED NOT NULL,
            id_status_novo TINYINT UNSIGNED NOT NULL,
            alterado_por MEDIUMINT UNSIGNED NULL,
            duracao_segundos INT UNSIGNED NULL,
            motivo VARCHAR(255) NULL
                COMMENT 'Ex: documentação inválida',
            correlation_id BINARY(16) NOT NULL
                DEFAULT (UUID_TO_BIN(UUID(), TRUE)),
            observacoes TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        ) 
        ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci
        PARTITION BY RANGE (YEAR(criado_em) * 100 + MONTH(criado_em)) (
            PARTITION p202602 VALUES LESS THAN (202603),
            PARTITION p202603 VALUES LESS THAN (202604),
            PARTITION pmax VALUES LESS THAN MAXVALUE
        );
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_hist_correlation' \
        ' ON analises_manuais_status_historico(correlation_id)')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_hist_analise_data' \
        ' ON analises_manuais_status_historico(id_analise, criado_em DESC)')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS analises_manuais_decisoes (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_analise BIGINT UNSIGNED NOT NULL,
            id_decisao_analise TINYINT UNSIGNED NOT NULL,
            id_analista MEDIUMINT UNSIGNED NULL,
            justificativa TEXT NOT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

            CONSTRAINT fk_decisao_analise
                FOREIGN KEY (id_decisao_analise)
                REFERENCES decisoes_analise(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                
            CONSTRAINT fk_decisao_analista
                FOREIGN KEY (id_analista)
                REFERENCES analistas_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
            
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_analise_decisao' \
        ' ON analises_manuais_decisoes(id_analise, id_decisao_analise)')

    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS origens_lock (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            descricao VARCHAR(255) NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_origem_lock_ordem (ordem_fluxo),
            UNIQUE KEY uk_origem_lock_ativo (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS analises_lock (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_analise BIGINT UNSIGNED NOT NULL,
            id_origem_lock TINYINT UNSIGNED NOT NULL,
            lock_token BINARY(16) NOT NULL
                DEFAULT (UUID_TO_BIN(UUID(), TRUE))
                COMMENT 'UUID binário que identifica o dono do lock',
            lock_versao INT UNSIGNED NOT NULL DEFAULT 1,
            locked_por INT UNSIGNED NULL
                COMMENT 'Analista ou worker que pegou a análise',
            prioridade_no_lock TINYINT UNSIGNED NULL
                COMMENT 'Snapshot da prioridade no momento do lock',
            expirado_em DATETIME NOT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_lock_analise
                FOREIGN KEY (id_analise)
                REFERENCES analises_manuais_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_lock_origem
                FOREIGN KEY (id_origem_lock)
                REFERENCES origens_lock(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_lock_analista
                FOREIGN KEY (locked_por)
                REFERENCES analistas_risco(id)
                ON DELETE SET NULL ON UPDATE CASCADE,
                   
            UNIQUE KEY uk_lock_analise (id_analise),
            UNIQUE KEY uk_lock_token (lock_token)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_lock_expiracao' \
        ' ON analises_lock(expirado_em)')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_lock_token' \
        ' ON analises_lock(lock_token)')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS fila_analise_risco (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_analise BIGINT UNSIGNED NOT NULL,
            versao_fluxo SMALLINT UNSIGNED NOT NULL,
            complexidade TINYINT UNSIGNED NOT NULL,
            prioridade TINYINT UNSIGNED NOT NULL
                CHECK(prioridade BETWEEN 1 AND 5)
                COMMENT '1 = critica, 5 = baixa',
            score_risco SMALLINT UNSIGNED NOT NULL
                CHECK(score_risco BETWEEN 0 AND 1000),
            peso_fila SMALLINT UNSIGNED NOT NULL,
            peso_calculado BIGINT AS
                (((6 - prioridade) * 10000) + (score_risco * 100) + peso_fila) STORED,
            pickup_token BINARY(16) NULL,
            entrou_na_fila_em DATETIME NOT NULL
                DEFAULT CURRENT_TIMESTAMP,
            sla_limite DATETIME NULL
                COMMENT 'Momento máximo para iniciar análise',
            sla_inicio_ate DATETIME NULL,
            sla_concluir_ate DATETIME NULL,
            reservado_por MEDIUMINT UNSIGNED NULL
                COMMENT 'Analista que puxou a fila',
            reservado_em DATETIME NULL,
            tentativas TINYINT UNSIGNED NOT NULL DEFAULT 0
                CHECK(tentativas BETWEEN 0 AND 10)
                COMMENT 'Quantas vezes voltou para fila',
            falha_processamento BOOLEAN NOT NULL DEFAULT FALSE,
            reprocessar_apos DATETIME NULL
                COMMENT 'Backoff automático',
            encerrado_em DATETIME NULL,
            correlation_id BINARY(16) NOT NULL
                DEFAULT (UUID_TO_BIN(UUID(), TRUE)),
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_fila_analise
                FOREIGN KEY (id_analise)
                REFERENCES analises_manuais_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
        
            CONSTRAINT fk_fila_reserva
                FOREIGN KEY (reservado_por)
                REFERENCES analistas_risco(id)
                ON DELETE SET NULL ON UPDATE CASCADE,
        
            CONSTRAINT chk_fila_reserva
                CHECK(
                   (reservado_por IS NULL AND reservado_em IS NULL)
                
                OR (reservado_por IS NOT NULL AND reservado_em IS NOT NULL)
            ),
                   
            CONSTRAINT fk_fila_encerrado
                CHECK(
                   (ativo = TRUE AND encerrado_em IS NULL)

                OR (ativo = FALSE AND encerrado_em IS NOT NULL)
            ),
        
            UNIQUE KEY uk_fila_analise_ativa (id_analise, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_fila_correlation' \
        ' ON fila_analise_risco(correlation_id)')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_fila_pickup ON fila_analise_risco('\
        'ativo_flag, reservado_por, reprocessar_apos, peso_calculado DESC)')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS tipos_erros_deadletter (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            descricao VARCHAR(255) NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

            UNIQUE KEY uk_tipo_deadletter_ordem (ordem_fluxo),
            UNIQUE KEY uk_tipo_deadletter_ativa (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS fila_analise_risco_deadletter (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_analise BIGINT UNSIGNED NOT NULL,
            id_tipo_deadletter TINYINT UNSIGNED NOT NULL,
            motivo_entrada VARCHAR(150) NOT NULL
                COMMENT 'Ex: timeout_worker, erro_integracao, payload_corrompido',
            worker_id VARCHAR(60) NULL,
            erro_detalhe TEXT NULL,
            tentativas INT UNSIGNED NOT NULL,
            ultima_tentativa_em DATETIME NOT NULL,
            prioridade_original TINYINT UNSIGNED NULL,
            peso_original SMALLINT UNSIGNED NULL,
            pode_reprocessar BOOLEAN NOT NULL DEFAULT FALSE
                COMMENT 'Se TRUE, pode voltar para fila principal',
            reprocessado BOOLEAN NOT NULL DEFAULT FALSE,
            reprocessado_em DATETIME NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_deadletter_analise
                FOREIGN KEY (id_analise)
                REFERENCES analises_manuais_risco(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT fk_deadletter_tipo
                FOREIGN KEY (id_tipo_deadletter)
                REFERENCES tipos_erros_deadletter(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_deadletter_reprocessar
                CHECK(
                   (pode_reprocessar = FALSE AND reprocessado = FALSE
                   AND reprocessado_em IS NULL)
                
                OR (pode_reprocessar = TRUE AND reprocessado = TRUE
                   AND reprocessado_em IS NOT NULL)
            ),
                   
            UNIQUE KEY uk_deadletter_analise (id_analise)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATe = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_deadletter_data' \
        ' ON fila_analise_risco_deadletter(criado_em DESC)')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_deadletter_reprocessar' \
        ' ON fila_analise_risco_deadletter(pode_reprocessar, reprocessado)')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS fila_analise_risco_deadletter_payload (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_deadletter BIGINT UNSIGNED NOT NULL,
            payload_snapshot JSON NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_deadletter_payload
                FOREIGN KEY (id_deadletter)
                REFERENCES fila_analise_risco_deadletter(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
                            
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_deadletter_payload_data' \
        ' ON fila_analise_risco_deadletter_payload(id_deadletter, criado_em DESC)')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS fila_analise_risco_deadletter_historico (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_deadletter BIGINT UNSIGNED NOT NULL
                COMMENT 'ID original da deadletter ativa',
            id_analise BIGINT UNSIGNED NOT NULL,
            id_tipo_deadletter TINYINT UNSIGNED NOT NULL,
            motivo_entrada VARCHAR(150) NOT NULL,
            erro_detalhe TEXT NULL,
            tentativas INT UNSIGNED NOT NULL,
            ultima_tentativa_em DATETIME NOT NULL,
            prioridade_original TINYINT UNSIGNED NULL,
            peso_original SMALLINT UNSIGNED NULL,
            pode_reprocessar BOOLEAN NOT NULL DEFAULT FALSE,
            reprocessado BOOLEAN NOT NULL DEFAULT FALSE,
            reprocessado_em DATETIME NULL,
            correlation_id BINARY(16) NOT NULL
                DEFAULT (UUID_TO_BIN(UUID(), TRUE)),
            worker_id VARCHAR(60) NULL,
            arquivado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                COMMENT 'Momento em que saiu da deadletter ativa',
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

            CONSTRAINT chk_deadletter_hist_reprocessar
                CHECK(
                   (pode_reprocessar = FALSE AND reprocessado = FALSE
                   AND reprocessado_em IS NULL)
                
                OR (pode_reprocessar = TRUE AND reprocessado = TRUE
                   AND reprocessado_em IS NOT NULL)
            )

        ) 
        ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci
        PARTITION BY RANGE (YEAR(arquivado_em)) (
            PARTITION p2026 VALUES LESS THAN (2027),
            PARTITION p2027 VALUES LESS THAN (2028)
        );
    ''')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_deadletter_hist_tipo' \
        ' ON fila_analise_risco_deadletter_historico(id_tipo_deadletter)')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_deadletter_hist_arquivado' \
        ' ON fila_analise_risco_deadletter_historico(arquivado_em DESC)')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_deadletter_hist_correlation_id' \
        ' ON fila_analise_risco_deadletter_historico(correlation_id)')
    
    cursor.execute(
        'CREATE INDEX IF NOT EXISTS idx_deadletter_hist_analise' \
        ' ON fila_analise_risco_deadletter_historico(id_analise, criado_em DESC)')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS fila_analise_risco_deadletter_historico_payload (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_deadletter_hist BIGINT UNSIGNED NOT NULL,
            payload_snapshot JSON NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_deadletter_hist_payload
                FOREIGN KEY (id_deadletter_hist)
                REFERENCES fila_analise_risco_deadletter_historico(id)
                ON DELETE RESTRICT ON UPDATE CASCADE
                
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS tipos_incidentes (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            descricao VARCHAR(255) NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_tipo_incidente_ordem (ordem_fluxo),
            UNIQUE KEY uk_tipo_incidente_ativo (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS status_incidentes (
            id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            descricao VARCHAR(255) NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_status_incidente_ordem (ordem_fluxo),
            UNIQUE KEY uk_status_incidente_ativo (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS origem_incidentes (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(30) NOT NULL
                CHECK(codigo REGEXP '^[a-z0-9_]+$'),
            ordem_fluxo TINYINT UNSIGNED NOT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            ativo_flag TINYINT AS
                (CASE WHEN ativo = TRUE THEN 1 ELSE NULL END) STORED,
            descricao VARCHAR(255) NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

            UNIQUE KEY uk_origem_incidente_ordem (ordem_fluxo),
            UNIQUE KEY uk_origem_incidente_ativo (codigo, ativo_flag)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS incidentes_risco (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_empresa INT UNSIGNED NOT NULL,
            id_tipo_incidente TINYINT UNSIGNED NOT NULL,
            id_status_incidente SMALLINT UNSIGNED NOT NULL,
            id_origem_incidenete TINYINT UNSIGNED NOT NULL,
            codigo_publico CHAR(26) NOT NULL
                COMMENT 'ULID para rastreamento externo',
            severidade TINYINT UNSIGNED NOT NULL
                COMMENT '1 = critica, 5 = baixa',
            titulo VARCHAR(150) NOT NULL,
            primeira_ocorrencia DATETIME NOT NULL,
            ultima_ocorrencia DATETIME NULL,
            atribuido_a INT UNSIGNED NULL,
            resolvido_por INT UNSIGNED NULL,
            resolucao TEXT NULL,
            descricao TEXT NULL,
            
                
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS entidades_financeiras (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_referencia BIGINT UNSIGNED NOT NULL,
            tipo VARCHAR(50) NOT NULL,
            descricao TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_entidade_ref_tipo (id_referencia, tipo)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS contas_financeiras (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_owner INT UNSIGNED NOT NULL,
            moeda CHAR(3) NOT NULL DEFAULT 'BRL'
                   CHECK(moeda = UPPER(moeda)),
            saldo_disponivel DECIMAL(14, 2) NOT NULL DEFAULT 0.00
                CHECK(saldo_disponivel >= 0),
            saldo_bloqueado DECIMAL(14, 2) NOT NULL DEFAULT 0.00
                CHECK(saldo_bloqueado >= 0),
            status ENUM(
                   'ativa', 
                   'inativa') NOT NULL DEFAULT 'ativa',
            version INT UNSIGNED NOT NULL DEFAULT 0,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_contas_owner
                FOREIGN KEY (id_owner)
                REFERENCES entidades_financeiras(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_contas_saldo_disponivel_bloqueado
                CHECK(saldo_disponivel + saldo_bloqueado >= 0),

            UNIQUE KEY uk_contas_owner (tipo, id_owner, moeda)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        "SHOW INDEX FROM contas_financeiras WHERE Key_name = 'idx_contas_owner'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_contas_owner ON contas_financeiras(tipo, id_owner)')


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
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        "SHOW INDEX FROM viagens_enderecos WHERE Key_name = 'idx_endereco_viagem'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_endereco_viagem ON viagens_enderecos(id_viagem)')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS metodos_snapshot (
            id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(50) NOT NULL,
            nome VARCHAR(100) NOT NULL,
            descricao TEXT NULL,
            ordem_exibicao TINYINT NOT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_metodo_codigo (codigo)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS status_pagamento (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(50) NOT NULL,
            descricao TEXT NULL,
            finalizador BOOLEAN NOT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_status_codigo (codigo)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS gateways (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            gateway VARCHAR(50) NOT NULL,
            gateway_transaction_id VARCHAR(100) NOT NULL,
            ativo BOOLEAN NOT NULL DEFAULT TRUE,
            descricao TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            UNIQUE KEY uk_gateways_gateway_tx (gateway, gateway_transaction_id)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS pagamentos (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_viagem INT UNSIGNED NOT NULL,
            id_passageiro INT UNSIGNED NOT NULL,
            id_metodo_snapshot SMALLINT UNSIGNED NOT NULL,
            id_status_pagamento TINYINT UNSIGNED NOT NULL,
            id_gateway BIGINT UNSIGNED NOT NULL,
            idempotency_key VARCHAR(64) NOT NULL,
            moeda CHAR(3) NOT NULL DEFAULT 'BRL'
                CHECK(moeda = UPPER(moeda)),
            metadata JSON NULL,
            valor_bruto DECIMAL(14, 2) NOT NULL CHECK(valor_bruto > 0),
            total_taxas DECIMAL(14, 2) NOT NULL CHECK(total_taxas >= 0),
            valor_liquido DECIMAL(14, 2) NOT NULL CHECK(valor_liquido >= 0),
            valor_desconto DECIMAL(14, 2) NOT NULL DEFAULT 0.00
                 CHECK(valor_desconto >= 0),
            valor_confirmado DECIMAL(14, 2) NULL
                CHECK(valor_confirmado IS NULL OR valor_confirmado >= 0),
            origem ENUM('passageiro', 'admin', 'sistema') NOT NULL,
            criado_por VARCHAR(50) NULL,
            tentativas SMALLINT UNSIGNED NOT NULL DEFAULT 0,
            confirmado_em DATETIME NULL,
            falhou_em DATETIME NULL,
            cancelado_em DATETIME NULL,
            descricao TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_pagamentos_viagem
                FOREIGN KEY (id_viagem)
                REFERENCES viagens(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_pagamentos_passageiro
                FOREIGN KEY (id_passageiro)
                REFERENCES passageiros(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_pagamentos_metodo
                FOREIGN KEY (id_metodo_snapshot)
                REFERENCES metodos_snapshot(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_pagamentos_status
                FOREIGN KEY (id_status_pagamento)
                REFERENCES status_pagamento(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_pagamentos_gateway
                FOREIGN KEY (id_gateway)
                REFERENCES gateways(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
            CONSTRAINT chk_pagamentos_liquido
                CHECK(valor_liquido = valor_bruto - total_taxas),
            
            UNIQUE KEY uk_pagamentos_idempotency_key (idempotency_key)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        "SHOW INDEX FROM pagamentos WHERE Key_name = 'idx_pagamentos_idempotency_key'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_pagamentos_idempotency_key ON pagamentos(idempotency_key)')
        
    cursor.execute(
        "SHOW INDEX FROM pagamentos WHERE Key_name = 'idx_pagamentos_gateway'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_pagamentos_gateway ON pagamentos(id_gateway)')


    cursor.execute(
        "SHOW INDEX FROM pagamentos WHERE Key_name = 'idx_pagamentos_data'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_pagamentos_data ON pagamentos(criado_em DESC)')
        
    cursor.execute(
        "SHOW INDEX FROM pagamentos WHERE Key_name = 'idx_pagamentos_status_data'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_pagamentos_status_data' \
            ' ON pagamentos(id_status_pagamento, criado_em DESC)')
        
    cursor.execute(
        "SHOW INDEX FROM pagamentos WHERE Key_name = 'idx_pagamentos_passageiro_data'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_pagamentos_passageiro_data' \
            ' ON pagamentos(id_passageiro, criado_em DESC)')
        
    cursor.execute(
        "SHOW INDEX FROM pagamentos WHERE Key_name = 'idx_pagamentos_viagem_status'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_pagamentos_viagem_status' \
            ' ON pagamentos(id_viagem, id_status_pagamento)')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS pagamento_eventos (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_pagamento BIGINT UNSIGNED NOT NULL,
            evento VARCHAR(50) NOT NULL,
            origem VARCHAR(50) NOT NULL,
            metadata JSON NULL,
            descricao TEXT NULL,
            payload JSON,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_eventos_pagamento
                FOREIGN KEY (id_pagamento)
                REFERENCES pagamentos(id)
                ON DELETE CASCADE ON UPDATE CASCADE
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        "SHOW INDEX FROM pagamentos_eventos WHERE Key_name = 'idx_eventos_pagamento_data'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_eventos_pagamento_data' \
            ' ON pagamentos_eventos(id_pagamento, criado_em DESC)')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS tipos_taxas (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(50) NOT NULL,
            descricao TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            UNIQUE KEY uk_tipos_codigo (codigo)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS pagamentos_taxas (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_pagamento BIGINT UNSIGNED NOT NULL,
            id_tipo_taxa BIGINT UNSIGNED NOT NULL,
            percentual DECIMAL(5, 2) NOT NULL CHECK(percentual > 0),
            valor_taxa DECIMAL(14, 2) NOT NULL CHECK(valor_taxa > 0),
            metadata JSON NULL,
            descricao TEXT NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

            CONSTRAINT fk_taxas_pagamento
                FOREIGN KEY (id_pagamento)
                REFERENCES pagamentos(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_taxas_tipo
                FOREIGN KEY (id_tipo_taxa)
                REFERENCES tipos_taxas(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            UNIQUE KEY uk_taxas_pagamento (id_pagamento, id_tipo_taxa)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

        
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS pagamentos_pix (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_pagamento BIGINT UNSIGNED NOT NULL,
            txid VARCHAR(35) NOT NULL,
            idempotency_key VARCHAR(64) NOT NULL,
            qr_code_payload TEXT NOT NULL,
            status ENUM(
                   'pendente', 
                   'processando', 
                   'confirmado', 
                   'expirado', 
                   'cancelado') NOT NULL DEFAULT 'pendente',
            liquidado_em DATETIME NULL,
            expira_em DATETIME NOT NULL,
            expirado_em DATETIME NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
                
            CONSTRAINT fk_pix_pagamento
                FOREIGN KEY (id_pagamento)
                REFERENCES pagamentos(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_pix_status_liquidado
                CHECK(
                   (status = 'confirmado' AND liquidado_em IS NOT NULL)
                   OR status <> 'confirmado'),
            
            CONSTRAINT chk_pix_liquidado_criado
                CHECK(liquidado_em IS NULL OR liquidado_em >= criado_em),
            
            UNIQUE KEY uk_pix_txid (txid),
            UNIQUE KEY uk_pix_idempotency_key (idempotency_key),
            UNIQUE KEY uk_pix_pagamento (id_pagamento)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute("SHOW INDEX FROM pagamentos_pix WHERE Key_name = 'idx_pix_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_pix_data ON pagamentos_pix(criado_em DESC)')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS credito_passageiro (
            id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_passageiro INT UNSIGNED NOT NULL,
            idempotency_key VARCHAR(64) NOT NULL,
            limite_total DECIMAL(14, 2) NOT NULL
                    CHECK(limite_total > 0),
            limite_utilizado DECIMAL(14, 2) NOT NULL
                    DEFAULT 0.00 CHECK(limite_utilizado >= 0),
            status ENUM(
                   'ativo', 
                   'bloqueado', 
                   'cancelado', 
                   'encerrado') NOT NULL DEFAULT 'ativo',
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_credito_passageiro
                FOREIGN KEY (id_passageiro)
                REFERENCES passageiros(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_credito_utilizado_total
                CHECK(limite_utilizado <= limite_total),
            
            UNIQUE KEY uk_credito_idempotency_key (idempotency_key),
            UNIQUE KEY uk_credito_passageiro (id_passageiro)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS parcelas_credito (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_pagamento BIGINT UNSIGNED NOT NULL,
            maximo_parcelas TINYINT UNSIGNED NOT NULL DEFAULT 12
                CHECK(maximo_parcelas = 12),
            numero_parcela TINYINT UNSIGNED NOT NULL,
            valor_total DECIMAL(14, 2) NOT NULL CHECK(valor_total > 0),
            valor_parcelado DECIMAL(14, 2) NOT NULL CHECK(valor_parcelado > 0),
            status ENUM(
                   'pendente', 
                   'paga', 
                   'cancelada') NOT NULL DEFAULT 'pendente',
            pago_em DATETIME NULL,
                   
            CONSTRAINT fk_parcelas_credito_pagamento
                FOREIGN KEY (id_pagamento)
                REFERENCES pagamentos(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                               
            CONSTRAINT chk_parcelas_credito_numero
                CHECK(numero_parcela BETWEEN 1 AND maximo_parcelas),
            
            CONSTRAINT chk_parcelas_credito_status_paga
                CHECK(
                   (status = 'paga' AND pago_em IS NOT NULL)
                   OR status <> 'paga'),
            UNIQUE KEY uk_parcelas_credito_pagamento (id_pagamento, numero_parcela)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS faturas_credito (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_credito_passageiro INT UNSIGNED NOT NULL,
            id_parcela_credito BIGINT UNSIGNED NOT NULL,
            vencimento DATE NOT NULL,
            vencido_em DATE NULL,
            data_fechamento DATE NOT NULL,
            status ENUM(
                   'aberta', 
                   'paga', 
                   'fechada', 
                   'atrasada', 
                   'cancelada') NOT NULL DEFAULT 'aberta',
            pago_em DATETIME NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_faturas_credito_passageiro
                FOREIGN KEY (id_credito_passageiro)
                REFERENCES credito_passageiro(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_faturas_parcela_credito
                FOREIGN KEY (id_parcela_credito)
                REFERENCES parcelas_credito(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_faturas_status_paga
                CHECK(
                   (status = 'paga' AND pago_em IS NOT NULL)
                   OR status <> 'paga'),

            UNIQUE KEY uk_faturas_parcela_status (id_parcela_credito, status),
            UNIQUE KEY uk_faturas_credito_status (id_credito_passageiro, status)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        "SHOW INDEX FROM faturas_credito WHERE Key_name = 'idx_faturas_data'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_faturas_data ON faturas_credito(criado_em DESC)')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS pagamentos_debito (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_pagamento BIGINT UNSIGNED NOT NULL,
            autorizacao VARCHAR(64) NOT NULL,
            idempotency_key VARCHAR(64) NOT NULL,
            status ENUM(
                   'pendente', 
                   'aprovado', 
                   'negado', 
                   'estornado') NOT NULL DEFAULT 'pendente',
            liquidado_em DATETIME NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_debito_pagamento
                FOREIGN KEY (id_pagamento)
                REFERENCES pagamentos(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_debito_status_liquidado
                CHECK((
                   status = 'aprovado' AND liquidado_em IS NOT NULL)
                   OR status <> 'aprovado'),
            
            UNIQUE KEY uk_debito_autorizacao (autorizacao),
            UNIQUE KEY uk_debito_idempotency_key (idempotency_key),
            UNIQUE KEY uk_debito_pagamento (id_pagamento)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        "SHOW INDEX FROM pagamentos_debito WHERE Key_name = 'idx_debito_data'")
    if not cursor.fetchone():
        cursor.execute('CREATE INDEX idx_debito_data ON pagamentos_debito(criado_em DESC)')
        

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS parcelas_boleto (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_pagamento BIGINT UNSIGNED NOT NULL,
            numero_parcela TINYINT UNSIGNED NOT NULL
                CHECK(numero_parcela BETWEEN 1 AND 12),
            valor_total DECIMAL(14, 2) NOT NULL CHECK(valor_total > 0),
            valor_parcelado DECIMAL(14, 2) NOT NULL CHECK(valor_parcelado > 0),
            status ENUM(
                   'pendente', 
                   'paga', 
                   'cancelada') NOT NULL DEFAULT 'pendente',
            pago_em DATETIME NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_parcelas_boleto_pagamento
                FOREIGN KEY (id_pagamento)
                REFERENCES pagamentos(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_parcelas_boleto_pago_status
                CHECK(
                   (status = 'paga' AND pago_em IS NOT NULL 
                   OR status <> 'paga')
                ),

            UNIQUE KEY uk_parcelas_boleto_pagamento (id_pagamento, numero_parcela)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
    
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS pagamentos_boleto (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_parcela_boleto BIGINT UNSIGNED NOT NULL,
            id_juros_boleto INT UNSIGNED NULL,
            codigo_barras VARCHAR(100) NOT NULL,
            idempotency_key VARCHAR(64) NOT NULL,
            status ENUM(
                   'emitido',
                   'pago',
                   'vencido',
                   'atrasado',
                   'cancelado'
                   ) NOT NULL DEFAULT 'emitido',
            vencimento DATE NOT NULL,
            vencido_em DATE NULL,
            pago_em DATETIME NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            atualizado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                ON UPDATE CURRENT_TIMESTAMP,
            
            CONSTRAINT fk_boleto_parcela
                FOREIGN KEY (id_parcela_boleto)
                REFERENCES parcelas_boleto(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT fk_boleto_juros
                FOREIGN KEY (id_juros_boleto)
                REFERENCES juros_boleto(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
                   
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
        "SHOW INDEX FROM pagamentos_boleto WHERE Key_name = 'idx_boleto_vencimento'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_boleto_vencimento ON pagamentos_boleto(vencimento)')
    
    cursor.execute(
        "SHOW INDEX FROM pagamentos_boleto WHERE Key_name = 'idx_boleto_parcela_status'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_boleto_parcela_status' \
            ' ON pagamentos_boleto(id_parcela_boleto, status)')
        
    cursor.execute(
        "SHOW INDEX FROM pagamentos_boleto WHERE Key_name = 'idx_boleto_juros_status'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_boleto_juros_status' \
            ' ON pagamentos_boleto(id_juros_boleto, status)')
    

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS juros_boleto (
            id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_pagamento_boleto BIGINT UNSIGNED NOT NULL,
            juros DECIMAL(5, 2) UNSIGNED NOT NULL
                DEFAULT 10 CHECK(juros >= 0),
            valor_sem_juros DECIMAL(14, 2) NOT NULL CHECK(valor_sem_juros > 0),
            valor_com_juros DECIMAL(14, 2) NOT NULL CHECK(valor_com_juros > 0),
            juros_em DATETIME NOT NULL,
            pago_em DATETIME NULL,
            status ENUM('aplicado', 'pago') NOT NULL DEFAULT 'aplicado',
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

            CONSTRAINT fk_juros_pagamento_boleto
                FOREIGN KEY (id_pagamento_boleto)
                REFERENCES pagamentos_boleto(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,

            CONSTRAINT chk_juros_status
                CHECK(
                   (status = 'aplicado' AND juros_em IS NOT NULL)
                   OR status <> 'aplicado'),
            
            CONSTRAINT chk_juros_pago_status
                CHECK((
                   status = 'pago' AND pago_em IS NOT NULL)
                   OR status <> 'pago'),

            UNIQUE KEY uk_juros_pagamento_boleto (id_pagamento_boleto)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')
    
    cursor.execute(
        "SHOW INDEX FROM juros_boleto WHERE Key_name = 'idx_juros_pagamento_boleto_status'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_juros_pagamento_boleto_status' \
            ' ON juros_boleto(id_pagamento_boleto, status)')
        
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS tipos_movimentacoes (
            id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            codigo VARCHAR(50) NOT NULL,
            natureza ENUM('entrada', 'saida') NOT NULL,
            descricao VARCHAR(255) NULL,
                   
            CONSTRAINT chk_mov_natureza_tipo
                CHECK(
                   (natureza = 'entrada' AND codigo IN ('credito', 'estorno', 'ajuste'))
                    OR natureza = 'saida' AND codigo IN ('debito', 'ajuste')
                ),

            UNIQUE KEY uk_tipos_codigo (codigo)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')


    cursor.execute('''
        CREATE TABLE IF NOT EXISTS movimentacoes_financeiras (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            id_conta BIGINT UNSIGNED NOT NULL,
            id_pagamento BIGINT UNSIGNED NOT NULL,
            id_tipo_movimentacao TINYINT UNSIGNED NOT NULL,
            idempotency_key VARCHAR(64) NOT NULL,
            direcao ENUM('credito', 'debito') NOT NULL,
            status ENUM(
                   'pendente', 
                   'processando', 
                   'confirmada', 
                   'expirada', 
                   'cancelada') NOT NULL DEFAULT 'pendente',
            ledger_id BINARY(16) NOT NULL,
            valor DECIMAL(14, 2) NOT NULL CHECK(valor > 0),
            saldo_anterior DECIMAL(14, 2) NOT NULL
                DEFAULT 0 CHECK(saldo_anterior >= 0),
            saldo_apos DECIMAL(14, 2) NOT NULL
                DEFAULT 0 CHECK(saldo_apos >= 0),
            impacto_saldo ENUM('disponivel', 'bloqueado') NOT NULL,
            tipo_referencia VARCHAR(100) NULL,
            liquidado_em DATETIME NULL,
            data_vencimento DATE NULL,
            criado_em TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   
            CONSTRAINT fk_mov_conta
                FOREIGN KEY (id_conta)
                REFERENCES contas_financeiras(id)
                ON DELETE RESTRICT ON UPDATE RESTRICT,
            
            CONSTRAINT fk_mov_pagamento
                FOREIGN KEY (id_pagamento)
                REFERENCES pagamentos(id)
                ON DELETE RESTRICT ON UPDATE RESTRICT,
            
            CONSTRAINT fk_mov_tipo_movimentacao
                FOREIGN KEY (id_tipo_movimentacao)
                REFERENCES tipos_movimentacoes(id)
                ON DELETE RESTRICT ON UPDATE CASCADE,
            
            CONSTRAINT chk_mov_status_liquidacao
                CHECK((status = 'confirmada' AND liquidado_em IS NOT NULL)
                OR status <> 'confirmada'),
            
            CONSTRAINT chk_mov_impacto
                CHECK(
                   (status = 'pendente' AND impacto_saldo = 'bloqueado')
                   OR status <> 'pendente'),
            
            UNIQUE KEY uk_mov_idempotency_key(idempotency_key),
            UNIQUE KEY uk_mov_ledger (ledger_id)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;
    ''')

    cursor.execute(
        "SHOW INDEX FROM movimentacoes_financeiras WHERE Key_name = 'idx_mov_ledger'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_mov_ledger ON movimentacoes_financeiras(ledger_id)')

    cursor.execute(
        "SHOW INDEX FROM movimentacoes_financeiras" \
        " WHERE Key_name = 'idx_mov_conta_id'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_mov_conta_id' \
            ' ON movimentacoes_financeiras(id_conta, id DESC)')
        
    cursor.execute(
        "SHOW INDEX FROM movimentacoes_financeiras" \
        " WHERE Key_name = 'idx_mov_conta_status_data'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_mov_conta_status_data ' \
            'ON movimentacoes_financeiras(id_conta, status, criado_em DESC)')
        
    cursor.execute(
        "SHOW INDEX FROM movimentacoes_financeiras" \
        " WHERE Key_name = 'idx_mov_pagamento_status_vencimento'")
    if not cursor.fetchone():
        cursor.execute(
            'CREATE INDEX idx_mov_pagamento_status_vencimento' \
            ' ON movimentacoes_financeiras(id_pagamento, status, data_vencimento)')


@app1.route('/admin/passageiros', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def listar_passageiros_admin():
    try:
        logger.info('Listando passageiros...')

        try:
            page = int(request.args.get('page', 1))
            limit = int(request.args.get('limit', 20))
        except ValueError as erro:
            logger.warning(
                'Parâmetros de páginação inválidos: %s', 
                erro)
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400
        
        if page < 1 or limit < 1 or limit > 50:
            logger.warning(
                'Parâmetros inválidos: page=%s, limit=%s.', 
                page, limit)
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

            logger.info('Listagem de passageiros bem-sucedida.')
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
            'Erro inesperado ao listar passageiros.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao listar passageiros!'}), 500


@app1.route('/admin/passageiros/<int:id_passageiro>', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def buscar_passageiro_admin(id_passageiro):
    try:
        logger.info(
            'Buscando passageiro id=%s...', id_passageiro)

        with conexao() as cursor:
            cursor.execute('''
                SELECT id, nome, telefone, status,
                       criado_em, atualizado_em
                    FROM passageiros WHERE id = %s''', (id_passageiro,))
            dado = cursor.fetchone()

            if not dado:
                logger.warning(
                    'Passageiro id=%s não encontrado.', id_passageiro)
                return jsonify({'erro': 'Passageiro não encontrado!'}), 404

            logger.info(
                'Busca de passageiro id=%s bem-sucedida.', id_passageiro)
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
            'Erro inesperado ao buscar passageiros.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao buscar passageiros!'}), 500


@app1.route('/register', methods=['POST'])
@limiter.limit('3 per minute')
def register():
    try:
        logger.info('Registrando usuário...')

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
            logger.warning("Campos obrigatórios: %s", ', '.join(faltando))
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
                    'Valor inválido para %s: %s', 
                    campo, dados.get(campo))
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400
            
        with conexao() as cursor:
            cursor.execute('SELECT id FROM usuarios WHERE usuario = %s',
                           (dados['usuario'],))
            
            if cursor.fetchone():
                logger.warning('Usuário existente.')
                return jsonify({'erro': 'Usuário já existe!'}), 409
            
            criar_usuario(
                cursor,
                dados['usuario'],
                dados['senha'],
                dados['role']
            )
            
            logger.info('Usuário criado.')
            return jsonify({'mensagem': 'Usuário criado com sucesso.'}), 201
        
    except Exception:
        logger.error(
            'Erro inesperado ao registrar usuário.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao registrar usuário!'}), 500


@app1.route('/login', methods=['POST'])
@limiter.limit('5 per minute')
def login():
    try:
        logger.info('Gerando tokens...')

        ip = request.headers.get('X-Forwarded-For', request.remote_addr)

        if ip_bloqueado(ip):
            logger.warning('IP bloqueado por brute force.')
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
            logger.warning("Campos obrigatórios: %s", ', '.join(faltando))
            return jsonify({'erro': f"Campos obrigatórios: {', '.join(faltando)}"}), 400

        for campo, regra in REGRAS.items():
            try:
                valor = str(dados[campo]).strip()

                if not regra(valor):
                    raise ValueError

                dados[campo] = valor

            except Exception:
                logger.warning(
                    'Valor inválido para %s: %s', 
                    campo, dados.get(campo))
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400

        with conexao() as cursor:
            cursor.execute('''
                SELECT id, senha_hash FROM usuarios
                    WHERE usuario = %s''',
                    (dados['usuario'],))
            
            usuario = cursor.fetchone()

            if not usuario:
                logger.warning('Falha de autenticação no login.')
                registrar_falha(ip)
                return jsonify({'erro': 'Falha de autenticação no login!'}), 401
            
            id_usuario_db, senha_hash = usuario

            if not bcrypt.checkpw(
                dados['senha'].encode(),
                senha_hash.encode()
            ):
                logger.warning('Falha de autenticação no login.')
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
            'Erro inesperado ao gerar token.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao gerar token!'}), 500


@app1.route('/refresh', methods=['POST'])
@limiter.limit('10 per minute')
def refresh():
    try:
        logger.info('Gerando refresh token...')

        refresh_token = request.cookies.get('refresh_token')

        if not refresh_token:
            logger.warning('Refresh token não enviado.')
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
                logger.warning('Refresh token revogado ou inexistente.')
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
            'Erro inesperado ao renovar token.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao renovar token!'}), 500


@app1.route('/logout', methods=['POST'])
@limiter.limit('10 per minute')
def logout():
    try:
        logger.info('Revogando refresh tokens...')

        refresh_token = request.cookies.get('refresh_token')
        
        if not refresh_token:
            logger.warning('Refresh token não enviado.')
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
            'Erro inesperado no logout.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado no logout!'}), 500


@app1.route('/admin/passageiros', methods=['POST'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def adicionar_passageiro_admin():
    try:
        logger.info('Adicionando passageiro...')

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
            logger.warning("Campos obrigatórios: %s", ', '.join(faltando))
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
                    'Valor inválido para %s: %s', 
                    campo, dados.get(campo))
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
            logger.info('Passageiro id=%s adicionado com sucesso.', novo_id)
            return jsonify({'mensagem': 'Passageiro adicionado com sucesso!',
                            'id': novo_id}), 201

    except Exception:
        logger.error(
            'Erro inesperado ao adicionar passageiro.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao adicionar passageiro!'}), 500


@app1.route('/admin/passageiros/<int:id_passageiro>', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def atualizar_passageiro_admin(id_passageiro):
    try:
        logger.info(
            'Atualizando passageiro id=%s...', id_passageiro)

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
            logger.warning('Nenhum campo enviado para a atualização.')
            return jsonify({'erro': 'Envie ao menos um campo para atualizar!'}), 400

        for campo, valor in enviados.items():
            try:
                valor = NORMALIZACOES[campo](valor)

                if not REGRAS[campo](valor):
                    raise ValueError

                enviados[campo] = valor

            except Exception:
                logger.warning(
                    'Valor inválido para %s: %s', 
                    campo, enviados.get(campo))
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
                        'Passageiro id=%s não encontrado.', id_passageiro)
                    return jsonify({'erro': 'Passageiro não encontrado!'}), 404
                
                logger.warning(
                    'Passageiro id=%s bloqueado.', id_passageiro)
                return jsonify(
                    {'erro': 'Passageiro bloqueado não pode ser atualizado!'}), 409

            logger.info(
                'Passageiro id=%s atualizado com sucesso.', id_passageiro)
            return '', 204

    except Exception:
        logger.error(
            'Erro inesperado ao atualizar passageiro.',  exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao atualizar passageiro!'}), 500


@app1.route('/admin/passageiros/<int:id_passageiro>/bloquear', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def bloquear_passageiro_admin(id_passageiro):
    try:
        logger.info('Bloqueando passageiro id=%s...', id_passageiro)
        
        with conexao() as cursor:
            cursor.execute(
                'SELECT status FROM passageiros WHERE id = %s', (id_passageiro,))
            
            passageiro = cursor.fetchone()

            if not passageiro:
                logger.warning(
                    'Passageiro id=%s não encontrado.', id_passageiro)
                return jsonify({'erro': 'Passageiro não encontrado!'}), 404
            
            if passageiro[0] == 'bloqueado':
                logger.warning(
                    'Passageiro id=%s já foi bloqueado.', id_passageiro)
                return jsonify({'erro': 'Passageiro já foi bloqueado!'}), 409
            
            cursor.execute(
                "UPDATE passageiros SET status = 'bloqueado' WHERE id = %s",
                (id_passageiro,))
            logger.info(
                'Passageiro id=%s bloqueado com sucesso.', id_passageiro)
            return '', 204
        
    except Exception:
        logger.error(
            'Erro inesperado ao bloquear passageiro.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao bloquear passageiro!'}), 500


@app1.route('/admin/passageiros/<int:id_passageiro>/reativar', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def reativar_passageiro_admin(id_passageiro):
    try:
        logger.info('Reativando passageiro com id=%s...', id_passageiro)
        with conexao() as cursor:
            cursor.execute(
                'SELECT status FROM passageiros WHERE id = %s', (id_passageiro,))
            
            passageiro = cursor.fetchone()

            if not passageiro:
                logger.warning(
                    'Passageiro id=%s não encontrado.', id_passageiro)
                return jsonify({'erro': 'Passsageiro não encontrado!'}), 404
            
            if passageiro[0] == 'ativo':
                logger.warning(
                    'Passageiro id=%s já foi ativado.', id_passageiro)
                return jsonify({'erro': 'Passageiro já foi ativado!'}), 409
            
            cursor.execute(
                "UPDATE passageiros SET status = 'ativo' WHERE id = %s",
                (id_passageiro,))
            
            logger.info(
                'Passageiro id=%s reativado com sucesso.', id_passageiro)
            return '', 204

    except Exception:
        logger.error(
            'Erro inesperado ao reativar passageiro.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao reativar passageiro!'}), 500


register_erro_handlers(app1)


app2 = Flask('API2')


@app2.route('/admin/motoristas', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('motorista', 'admin')
def listar_motoristas_admin():
    try:
        logger.info('Listando motoristas...')

        try:
            page = int(request.args.get('page', 1))
            limit = int(request.args.get('limit', 20))
        except ValueError as erro:
            logger.warning(
                'Parâmetros de páginação inválidos: %s', erro)
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400
        
        if page < 1 or limit < 1 or limit > 50:
            logger.warning(
                'Parâmetros inválidos: page=%s, limit=%s', page, limit)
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

            logger.info('Listagem de motoristas bem-sucedida.')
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
            'Erro inesperado ao listar motoristas.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao listar motoristas!'}), 500


@app2.route('/admin/motoristas/<int:id_motorista>', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('motorista', 'admin')
def buscar_motorista_admin(id_motorista):
    try:
        logger.info('Buscando motorista id=%s...', id_motorista)
        
        with conexao() as cursor:
            cursor.execute('''
                SELECT id, nome, telefone, categoria_cnh,
                       placa, modelo_carro, ano_carro, status,
                       criado_em, atualizado_em
                    FROM motoristas WHERE id = %s''',
                    (id_motorista,))
            dado = cursor.fetchone()

            if not dado:
                logger.warning('Motorista id=%s não encontrado.', id_motorista)
                return jsonify({'erro': 'Motorista não encontrado!'}), 404

            logger.info(
                'Busca de motorista id=%s bem-sucedida.', id_motorista)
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
        logger.error(
            'Erro inesperado ao buscar motorista.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao buscar motorista!'}), 500


@app2.route('/admin/motoristas', methods=['POST'])
@limiter.limit('100 per hour')
@rota_protegida('motorista', 'admin')
def adicionar_motorista_admin():
    try:
        logger.info('Adicionando motorista...')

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
            logger.warning("Campos obrigatórios: %s", ', '.join(faltando))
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
                    'Valor inválido para %s: %s', campo, dados.get(campo))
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

            id_motorista = cursor.lastrowid

            cursor.execute('''
                INSERT INTO saldos_motoristas
                    (id_motorista, saldo_disponivel, saldo_bloqueado)
                    VALUES (%s, 0, 0)''', (id_motorista,))

            logger.info(
                'Motorista id=%s adicionado com sucesso.', id_motorista)
            return jsonify({'mensagem': 'Motorista adicionado!',
                            'id': id_motorista}), 201

    except Exception:
        logger.error(
            'Erro inesperado ao adicionar motorista.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao adicionar motorista!'}), 500


@app2.route('/admin/motoristas/<int:id_motorista>', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('motorista', 'admin')
def atualizar_motorista_admin(id_motorista):
    try:
        logger.info(
            'Atualizando motorista id=%s...', id_motorista)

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
            logger.warning('Nenhum campo enviado para a atualização.')
            return jsonify({'erro': 'Envie ao menos um campo para atualizar!'}), 400

        for campo, valor in enviados.items():
            try:
                valor = NORMALIZACOES[campo](valor)

                if not REGRAS[campo](valor):
                    raise ValueError

                enviados[campo] = valor

            except Exception:
                logger.warning(
                    'Valor inválido para %s: %s', campo, enviados.get(campo))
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
                        'Motorista id=%s não encontrado.', id_motorista)
                    return jsonify({'erro': 'Motorista não encontrado!'}), 404
                logger.warning(
                    'Motorista id=%s bloqueado.', id_motorista)
                return jsonify(
                    {'erro': 'Motorista bloqueado não pode ser atualizado.'}), 409

            logger.info('Motorista id=%s atualizado com sucesso.', id_motorista)
            return '', 204

    except Exception:
        logger.error(
            'Erro inesperado ao atualizar motorista.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao atualizar motorista!'}), 500


@app2.route('/admin/motoristas/<int:id_motorista>/bloquear', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('motorista', 'admin')
def bloquear_motorista_admin(id_motorista):
    try:
        logger.info('Bloqueando motorista id=%s...', id_motorista)

        with conexao() as cursor:
            cursor.execute(
                'SELECT status FROM motoristas WHERE id = %s',
                    (id_motorista,))
            motorista = cursor.fetchone()

            if not motorista:
                logger.warning(
                    'Motorista id=%s não encontrado.', id_motorista)
                return jsonify({'erro': 'Motorista não encontrado!'}), 404
            
            if motorista[0] == 'bloqueado':
                logger.warning(
                    'Motorista id=%s já está bloqueado.', id_motorista)
                return jsonify(
                    {'erro': 'Motorista já está bloqueado!'}), 409
            
            cursor.execute('''
                UPDATE motoristas SET
                     status = 'bloqueado' WHERE id = %s''',
                     (id_motorista,))

            logger.info('Motorista id=%s bloqueado com sucesso.', id_motorista)
            return '', 204
        
    except Exception:
        logger.error(
            'Erro inesperado ao bloquear motorista.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao bloquear motorista!'}), 500


@app2.route('/admin/motoristas/<int:id_motorista>/reativar', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('motorista', 'admin')
def reativar_motorista_admin(id_motorista):
    try:
        logger.info('Reativando motorista id=%s...', id_motorista)

        with conexao() as cursor:
            cursor.execute(
                'SELECT status FROM motoristas WHERE id = %s',
                (id_motorista,))
            
            motorista = cursor.fetchone()

            if not motorista:
                logger.warning(
                    'Motorista id=%s não encontrado.', id_motorista)
                return jsonify({'erro': 'Motorista não encontrado!'}), 404
            
            if motorista[0] == 'ativo':
                logger.warning(
                    'Motorista id=%s já está ativado.', id_motorista)
                return jsonify({'erro': 'Motorista já está ativado!'}), 409
            
            cursor.execute(
                "UPDATE motoristas SET status = 'ativo' WHERE id = %s",
                (id_motorista,))
            
            logger.info('Motorista id=%s reativado com sucesso.', id_motorista)
            return '', 204
        
    except Exception:
        logger.error(
            'Erro inesperado ao reativar motorista.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao reativar motorista!'}), 500


register_erro_handlers(app2)


app3 = Flask('API3')


@app3.route('/admin/viagens', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def listar_viagens_admin():
    try:
        logger.info('Listando viagens...')

        try:
            page = int(request.args.get('page', 1))
            limit = int(request.args.get('limit', 20))
        except ValueError as erro:
            logger.warning(
                'Parâmetros de páginação inválidos: %s', erro)
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400

        if page < 1 or limit < 1 or limit > 50:
            logger.warning(
                'Parâmetros inválidos: page=%s, limit=%s', page, limit)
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

            logger.info('Listagem de viagens bem-sucedida.')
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
        logger.error('Erro inesperado ao listar viagens.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao listar viagens!'}), 500


@app3.route('/admin/viagens/<int:id_viagem>', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def buscar_viagem_admin(id_viagem):
    try:
        logger.info('Buscando viagem id=%s...', id_viagem)

        with conexao() as cursor:
            cursor.execute('''
                SELECT id, id_passageiro, id_motorista, km, valor_por_km,
                       total, status, criado_em, status_atualizado_em
                    FROM viagens WHERE id = %s''', (id_viagem,))

            dado = cursor.fetchone()

            if not dado:
                logger.warning('Viagem id=%s não encontrada.', id_viagem)
                return jsonify({'erro': 'Viagem não encontrada!'}), 404

            logger.info('Busca de viagem id=%s bem-sucedida.', id_viagem)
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
            'Erro inesperado ao buscar viagem.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao buscar viagem!'}), 500


@app3.route('/admin/viagens/<int:id_viagem>/detalhes', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def detalhar_viagem_admin(id_viagem):
    try:
        logger.info('Detalhando viagem id=%s...', id_viagem)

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
                logger.warning('Viagem id=%s não encontrada.', id_viagem)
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

            logger.info(
                'Detalhes de viagem id=%s retornados com sucesso.', id_viagem)
            return jsonify(viagem), 200
    
    except Exception:
        logger.error(
            'Erro inesperado ao detalhar viagem.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao detalhar viagem!'}), 500
    

@app3.route('/admin/viagens', methods=['POST'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def criar_viagem_admin():
    try:
        logger.info('Criando viagem...')

        dados = validar_json()

        if 'enderecos' not in dados or not dados['enderecos']:
            logger.warning('Endereços não enviado.')
            return jsonify({'erro': 'Viagens deve ter enderecos!'}), 400

        if not isinstance(dados['enderecos'], list):
            logger.warning('Endereços deve ser uma lista.')
            return jsonify({'erro': 'Endereços deve ser uma lista!'}), 400
        
        tipo = [str(e.get('tipo')).strip().lower() for e in dados['enderecos']]
        if tipo.count('origem') != 1 or tipo.count('destino') != 1:
            logger.warning(
                'Viagem deve ter exatamente uma origem e um destino.')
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
            logger.warning("Campos obrigatórios: %s", ', '.join(faltando))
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
                    'Valor inválido para %s: %s', campo, dados.get(campo))
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400

        with conexao() as cursor:
            cursor.execute('''
                SELECT status FROM passageiros WHERE id = %s''',
                        (dados['id_passageiro'],))

            passageiro = cursor.fetchone()

            if not passageiro:
                logger.warning(
                    "Passageiro id=%s não encontrado.", dados['id_passageiro'])
                return jsonify({'erro': 'Passageiro não encontrado!'}), 404
            
            if passageiro[0] == 'bloqueado':
                logger.warning(
                    "Passageiro id=%s bloqueado.", dados['id_passageiro'])
                return jsonify({'erro': 'Passageiro inativo para viagem!'}), 409
            
            cursor.execute('''
                SELECT id FROM viagens WHERE id_passageiro = %s
                    AND status IN ('criada', 'em_andamento', 'aguardando_pagamento')
                    FOR UPDATE''',
                (dados['id_passageiro'],))
            
            if cursor.fetchone():
                logger.warning(
                    "Viagem de passageiro id=%s já existe.", dados['id_passageiro'])
                return jsonify({'erro': 'Viagem de passageiro já existe!'}), 409

            cursor.execute('''
                SELECT status
                    FROM motoristas WHERE id = %s''',
                    (dados['id_motorista'],))
            
            motorista = cursor.fetchone()

            if not motorista:
                logger.warning(
                    "Motorista id=%s não encontrado.", dados['id_motorista'])
                return jsonify({'erro': 'Motorista não encontrado!'}), 404
            
            if motorista[0] == 'bloqueado':
                logger.warning(
                    "Motorista id=%s bloqueado.", dados['id_motorista'])
                return jsonify({'erro': 'Motorista inativo para viagem!'}), 409
            
            cursor.execute('''
                SELECT id FROM viagens WHERE id_motorista = %s
                    AND status IN ('criada', 'em_andamento', 'aguardando_pagamento')
                    FOR UPDATE''',
                    (dados['id_motorista'],))
            
            if cursor.fetchone():
                logger.warning(
                    "Motorista id=%s não está disponível.", dados['id_motorista'])
                return jsonify({'erro': 'Motorista não está disponível no momento!'}), 409

            try:
                km = Decimal(str(dados['km'])).quantize(Decimal('0.01'))
                valor_por_km = Decimal(str(dados['valor_por_km'])).quantize(
                    Decimal('0.01'))
            except InvalidOperation as erro:
                logger.warning(
                    'Erro ao válidar dados: %s', erro)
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
                        "Campos obrigatórios no endereço: %s", 
                        ', '.join(faltando))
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
                            'Valor inválido para %s: %s', campo, endereco.get(campo))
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

            logger.info('Viagem id=%s criada com sucesso.', id_viagem)
            return jsonify({
                'mensagem': 'Viagem criada com sucesso!',
                'id': id_viagem,
                'total': total
            }), 201

    except Exception:
        logger.error(
            'Erro inesperado ao criar viagem.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao criar viagem!'}), 500
    

@app3.route('/admin/viagens/<int:id_viagem>/enderecos/origem', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def atualizar_endereco_origem_admin(id_viagem):
    try:
        logger.info(
            'Atualizando endereço de viagem id=%s do tipo origem...', id_viagem)
        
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
            logger.warning("Nenhum campo enviado para a atualização.")
            return jsonify({'erro': 'Envie ao menos um campo para atualizar!'}), 400
        
        for campo, valor in enviados.items():
            try:
                valor = NORMALIZACOES[campo](valor)

                if not REGRAS[campo](valor):
                    raise ValueError
                
                enviados[campo] = valor

            except Exception:
                logger.warning(
                    'Valor inválido para %s: %s', campo, enviados.get(campo))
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
                    'Viagem id=%s não encontrada.', id_viagem)
                return jsonify({'erro': 'Viagem não encontrada!'}), 404
            
            if status[0] != 'criada':
                logger.warning(
                    'Endereço de viagem id=%s não pode ser alterado.', id_viagem)
                return jsonify(
                    {'erro': 'Endereço só pode ser alterado com a viagem criada!'}), 409
            
            cursor.execute(
                "SELECT id FROM viagens_enderecos WHERE id_viagem = %s"
                "   AND tipo = 'origem' FOR UPDATE",
                (id_viagem,))

            if not cursor.fetchone():
                logger.warning(
                    'Endereço de viagem id=%s do tipo origem não encontrado.', id_viagem)
                return jsonify({
                    'erro': 'Endereço de viagem do tipo origem não encontrado!'}), 404
            
            cursor.execute(query, valores)

            logger.info(
                'Endereço de viagem id=%s do tipo origem atualizado com sucesso.', 
                id_viagem)
            return '', 204
        
    except Exception:
        logger.error(
            'Erro inesperado ao atualizar endereço de viagem do tipo origem.',
            exc_info=True)
        return jsonify({
            'erro': '''Erro inesperado ao atualizar endereço
                       de viagem do tipo origem!'''}), 500
    

@app3.route('/admin/viagens/<int:id_viagem>/enderecos/destino', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def atualizar_endereco_destino_admin(id_viagem):
    try:
        logger.info(
            'Atualizando endereço de viagem id=%s do tipo destino...', id_viagem)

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
            logger.warning('Nenhum campo enviado para a atualização.')
            return jsonify({'erro': 'Envie ao menos um campo para atualizar!'}), 400
        
        for campo, valor in enviados.items():
            try:
                valor = NORMALIZACOES[campo](valor)

                if not REGRAS[campo](valor):
                    raise ValueError

                enviados[campo] = valor

            except Exception:
                logger.warning(
                    'Valor inválido para %s: %s.', campo, enviados.get(campo))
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
                    'Viagem id=%s não encontrada.', id_viagem)
                return jsonify({'erro': 'Viagem não encontrada!'}), 404
            
            if status[0] != 'criada':
                logger.warning(
                    'Endereço de viagem id=%s não pode ser alterado.', id_viagem)
                return jsonify(
                    {'erro': 'Endereço só pode ser alterado com a viagem criada!'}), 409
            
            cursor.execute(
                "SELECT id FROM viagens_enderecos WHERE id_viagem = %s"
                "  AND tipo = 'destino' FOR UPDATE", 
                (id_viagem,))
            
            if not cursor.fetchone():
                logger.warning(
                    'Endereço de viagem id=%s do tipo destino não encontrado.', 
                    id_viagem)
                return jsonify(
                    {'erro': 'Endereço de viagem do tipo destino não encontrado.'}), 404
            
            cursor.execute(query, valores)

            logger.info(
                'Endereço de viagem id=%s do tipo destino atualizado com sucesso.', 
                id_viagem)
            return '', 204
    
    except Exception:
        logger.error(
            'Erro inesperado ao atualizar endereço de viagem do tipo destino.', 
            exc_info=True)
        return jsonify(
            {'erro': '''Erro inesperado ao atualizar endereço
                        de viagem do tipo destino!'''}), 500
        

@app3.route('/admin/viagens/<int:id_viagem>/cancelar', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def cancelar_viagem_admin(id_viagem):
    try:
        logger.info('Cancelar viagem id=%s...', id_viagem)

        with conexao() as cursor:
            cursor.execute(
                "UPDATE viagens SET status = 'cancelada' WHERE id = %s" \
                "   AND status = 'criada'", (id_viagem,))
            
            if cursor.rowcount == 0:
                cursor.execute('SELECT id FROM viagens WHERE id = %s', (id_viagem,))
                if not cursor.fetchone():
                    logger.warning('Viagem id=%s não encontrada.', id_viagem)
                    return jsonify({'erro': 'Viagem não encontrada!'}), 404
                logger.warning(
                    'Cancelamento inválido para viagem id=%s. Status incompatível.',
                    id_viagem)
                return jsonify(
                    {'erro': '''Cancelamento inválido para viagem
                                id=%s. Status incompatível!'''}), 409
            
            logger.info('Viagem id=%s cancelada com sucesso.', id_viagem)
            return '', 204
    
    except Exception:
        logger.error('Erro inesperado ao cancelar viagem.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao cancelar viagem!'}), 500


@app3.route('/admin/viagens/<int:id_viagem>/iniciar', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def iniciar_viagem_admin(id_viagem):
    try:
        logger.info('Iniciando viagem id=%s...', id_viagem)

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
                        'Viagem id=%s não encontrada.', id_viagem)
                    return jsonify({'erro': 'Viagem não encontrada!'}), 404
                logger.warning(
                    'Viagem id=%s precisar estar criada para ser iniciada.', id_viagem)
                return jsonify(
                    {'erro': 'Viagem precisar estar criada para ser iniciada!'}), 409
            
            logger.info('Viagem id=%s iniciada com sucesso.', id_viagem)
            return '', 204
            
    except Exception:
        logger.error('Erro inesperado ao iniciar viagem.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao iniciar viagem!'}), 500
    

@app3.route('/admin/viagens/<int:id_viagem>/aguardando-pagamento', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'motorista', 'admin')
def aguardando_pagamento_viagem_admin(id_viagem):
    try:
        logger.info(
            'Aguardando pagamento de viagem id=%s...', id_viagem)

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
                        'Viagem id=%s não encontrada.', id_viagem)
                    return jsonify({'erro': 'Viagem não encontrada!'}), 404
                logger.warning(
                    'Viagem id=%s Viagem deve estar em andamento para aguardar pagamento.',
                      id_viagem)
                return jsonify(
                    {'erro': 'Viagem deve estar em andamento para aguardar pagamento!'}
                    ), 409
                
            logger.info(
                'Viagem id=%s aguardando pagamento.', id_viagem)
            return '', 204
            
    except Exception:
        logger.error(
            'Erro inesperado ao aguardar pagamento de viagem.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao aguardar pagamento de viagem!'}), 500


register_erro_handlers(app3)


app4 = Flask('API4')


@app4.route('/pagamentos/pix/passageiros/<int:id_passageiro>', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro')
def listar_pagamentos_pix_passageiro(id_passageiro):
    try:
        logger.info(
            'Listando pagamentos PIX de passageiro id=%s...', id_passageiro)
        
        if g.id_passageiro != id_passageiro:
            logger.warning(
                'Acesso não autorizado | id_passageiro=%s | token_sub=%s', 
                id_passageiro, g.id_passageiro)
            return jsonify({'erro': 'Acesso não autorizado!'}), 403
        
        try:
            page = int(request.args.get('page', 1))
            limit = int(request.args.get('limit', 20))
        except ValueError as erro:
            logger.warning('Parâmetros de páginação inválidos: %s', erro)
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400

        if page < 1 or limit < 1 or limit > 50:
            logger.warning(
                'Parâmetros inválidos: page=%s, limit=%s', page, limit)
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
                    'Nenhum pagamento PIX de passageiro id=%s encontrado.',
                    id_passageiro)
                return jsonify([]), 200
            
            logger.info(
                'Listagem de pagamentos PIX de passageiro id=%s bem-sucedida.', 
                id_passageiro)
            return jsonify(dados), 200
    
    except Exception:
        logger.error(
            'Erro inesperado ao listar pagamentos via PIX de passageiro.', exc_info=True)
        return jsonify(
            {'erro': 'Erro inesperado ao listar pagamentos PIX de passageiro!'}), 500
    

@app4.route('/passageiros/<int:id_passageiro>/pagamentos/pix/<int:id_pagamento_pix>',
             methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro')
def buscar_pagamento_pix_passageiro(id_passageiro, id_pagamento_pix):
    try:
        logger.info(
            'Buscando pagamento PIX de passageiro id=%s', id_passageiro)
        
        if g.id_passageiro != id_passageiro:
            logger.warning(
                'Acesso não autorizado | id_passageiro=%s | token_sub=%s', 
                id_passageiro, g.id_passageiro)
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
                logger.warning(
                    'Pagamento PIX de passageiro id=%s não encontrado.', id_passageiro)
                return jsonify({'erro': 'Pagamento PIX de passageiro não encontrado!'}), 404
            
            logger.info(
                'Busca de pagamento PIX de passageiro id=%s bem-sucedida.', id_passageiro)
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
    
    except Exception:
        logger.error(
            'Erro inesperado ao buscar pagamento PIX de passageiro.', exc_info=True)
        return jsonify(
            {'erro': 'Erro inesperado ao buscar pagamento PIX de passageiro!'}), 500


@app4.route('/admin/pagamentos/pix', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('admin')
def listar_pagamentos_pix_admin():
    try:
        logger.info('Listando pagamentos PIX...')

        try:
            page = int(request.args.get('page', 1))
            limit = int(request.args.get('limit', 20))
        except ValueError as erro:
            logger.warning('Parâmetros de páginação inválidos: %s', erro)
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400

        if page < 1 or limit < 1 or limit > 50:
            logger.warning(
                'Parâmetros inválidos: page=%s, limit=%s', page, limit)
            return jsonify({'erro': 'Parâmetros de páginação inválidos!'}), 400
        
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
                logger.info('Nenhum pagamento PIX encontrado.')
                return jsonify([]), 200

            logger.info('Listagem de pagamentos PIX bem-sucedida.')
            return jsonify(dados), 200

    except Exception:
        logger.error('Erro inesperado ao listar pagamentos PIX.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao listar pagamentos PIX!'}), 500


@app4.route('/admin/pagamentos/pix/<int:id_pagamento_pix>', methods=['GET'])
@limiter.limit('100 per hour')
@rota_protegida('admin')
def buscar_pagamento_pix_admin(id_pagamento_pix):
    try:
        logger.info('Buscando pagamento PIX id=%s...', id_pagamento_pix)

        with conexao() as cursor:
            cursor.execute('''
                SELECT id, id_viagem, id_passageiro, txid, idempotency_key, 
                       valor, qr_code_payload, status, liquidado_em, expira_em, 
                       expirado_em, criado_em, atualizado_em
                    FROM pagamentos_pix WHERE id = %s''',
                    (id_pagamento_pix,))
            
            dado = cursor.fetchone()

            if not dado:
                logger.warning('Pagamento PIX id=%s não encontrado.', id_pagamento_pix)
                return jsonify({'erro': 'Pagamento PIX não encontrado!'}), 404
            
            logger.info('Busca de pagamento PIX id=%s bem-sucedida.', id_pagamento_pix)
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
        
    except Exception:
        logger.error(
            'Erro inesperado ao buscar pagamento PIX.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao buscar pagamento PIX!'}), 500
    

@app4.route('/admin/pagamentos/pix/<int:id_pagamento_pix>/ajuste', methods=['POST'])
@limiter.limit('100 per hour')
@rota_protegida('admin')
def ajustar_pagamento_pix_admin(id_pagamento_pix):
    try:
        logger.info('Ajuste financeiro de pagamento PIX id=%s', id_pagamento_pix)
        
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
            logger.warning("Campos obrigatórios: %s", ', '.join(faltando))
            return jsonify({'erro': f"Campos obrigatórios: {', '.join(faltando)}"}), 400
        
        for campo, regra in REGRAS.items():
            try:
                valor = dados[campo]
                valor = NORMALIZACOES[campo](valor)

                if not regra(valor):
                    raise

                dados[campo] = valor

            except Exception:
                logger.warning(
                    'Valor inválido para %s: %s', campo, dados.get(campo))
                return jsonify({'erro': f'Valor inválido para {campo}!'}), 400
            
        with conexao() as cursor:
            cursor.execute('''
                SELECT v.id_passageiro, v.id_motorista, p.status FROM viagens v
                    INNER JOIN pagamentos_pix p ON v.id = p.id_viagem
                    WHERE p.id = %s''', (id_pagamento_pix,))
            
            pagamento_pix = cursor.fetchone()

            if not pagamento_pix:
                logger.warning(
                    'Pagamento PIX id=%s não encontrado.', id_pagamento_pix)
                return jsonify({'erro': 'Pagamento PIX não encontrado!'}), 404
            
            id_passageiro, id_motorista, status_pagamento_pix = pagamento_pix

            if status_pagamento_pix != 'confirmado':
                logger.warning(
                    'Pagamento PIX id=%s não confirmado não pode ser ajustado',
                      id_pagamento_pix)
                return jsonify(
                    {'erro': 'Ajuste permitido apenas para PIX confirmado.'}), 409

            cursor.execute(
                "SELECT id, metodo FROM pagamentos" \
                "   WHERE id_passageiro = %s", 
                (id_passageiro,))
            
            pagamento = cursor.fetchone()

            if not pagamento:
                logger.warning('Pagamento PIX id=%s não encontrado.', id_pagamento_pix)
                return jsonify({'erro': 'Pagamento PIX não encontrado!'}), 404
            
            id_pagamento, metodo = pagamento

            if metodo != 'pix':
                logger.warning('Pagamento id=%s não é de PIX.', id_pagamento_pix)
                return jsonify({'erro' : 'Pagamento não é de PIX!'}), 409
            
            cursor.execute(
                "SELECT status FROM movimentacoes_financeiras" \
                "   WHERE id_pagamento = %s", (id_pagamento,))
            
            status_mov = cursor.fetchone()

            if not status_mov:
                logger.warning(
                    'Pagamento PIX id=%s não encontrado.', id_pagamento_pix)
                return jsonify({'erro': 'Pagamento PIX não encontrado!'}), 404
            
            if status_mov[0] != 'confirmada':
                logger.warning(
                    'Pagamento PIX id=%s não confirmado não pode ser ajustado.',
                    id_pagamento_pix)
                return jsonify(
                    {'erro': 'Pagamento PIX não confirmado não pode ser ajustado!'}), 409

            cursor.execute(
                "SELECT id FROM movimentacoes_financeiras"\
                "   WHERE id_pagamento = %s AND tipo = 'ajuste'"\
                "   FOR UPDATE",
                    (id_pagamento,))
            
            if cursor.fetchone():
                logger.warning(
                    'Pagamento PIX id=%s já foi ajustado.', id_pagamento_pix)
                return jsonify({'erro': 'Pagamento PIX já foi ajustado!'}), 409
            
            idempotency_key = request.headers.get('Idempotency-Key')
            if not idempotency_key:
                logger.warning('Idempotency-Key ausente ao fazer ajuste.')
                return jsonify(
                    {'erro': 'Idempotency-Key ausente. Gere UUID e envie no header!'}), 400
            
            try:
                uuid.UUID(idempotency_key)
            except ValueError as erro:
                logger.warning('Idempotency-Key inválida: %s', erro)
                return jsonify(
                    {'erro': 'Idempotency-Key inválida. Use o formato UUID V4'}), 400
            
            cursor.execute(
                "SELECT id FROM movimentacoes_financeiras WHERE idempotency_key = %s",
                (idempotency_key,))
            
            if cursor.fetchone():
                logger.warning('Idempotency-Key existente: %s', idempotency_key)
                return jsonify({'erro': 'Idempotency-Key enviada já existe!'}), 409
            
            cursor.execute('''
                INSERT INTO movimentacoes_financeiras
                    (id_motorista, id_pagamento, idempotency_key, tipo,
                    status, natureza, valor, impacto_saldo, descricao)
                    VALUES
                    (%s, %s, %s, 'ajuste', 'confirmada', 'entrada',
                     %s, %s, %s)''',
                    (id_motorista, id_pagamento, idempotency_key, dados['valor'],
                    dados['impacto_saldo'], dados['descricao']))
            
            cursor.execute('''
                INSERT INTO pagamentos
                    (id_passageiro, metodo, moeda, origem, criado_por)
                    VALUES
                    (%s, 'pix', 'BRL', 'admin', 'admin')''', 
                    (id_passageiro, dados['valor']))
            
            logger.info(
                "EVENT=PIX_ADJUSTMENT pagamento=%s valor=%s impacto_saldo=%s",
                id_pagamento_pix, dados['valor'], dados['impacto_saldo'])
            return jsonify({'mensagem': 'Ajuste realizado com sucesso!'}), 201
    
    except Exception:
        logger.error('Erro inesperado ao ajustar pagamento PIX.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao ajustar pagamento PIX!'}), 500


@app4.route('/admin/pagamentos/pix', methods=['POST'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def criar_pagamento_pix_admin():
    try:
        logger.info('Criando pagamento PIX...')

        dados = validar_json()

        if 'id_viagem' not in dados or dados['id_viagem'] is None:
            logger.warning('Id_viagem inválido.')
            return jsonify({'erro': 'Campo id_viagem válido é obrigatório!'}), 400
        
        try:
            dados['id_viagem'] = int(dados['id_viagem'])
        except ValueError as erro:
            logger.warning('Id_viagem inválido: %s', erro)
            return jsonify({'erro': 'Id_viagem inválido!'}), 400

        with conexao() as cursor:
            cursor.execute(
                "SELECT id FROM pagamentos_pix WHERE id_viagem = %s" \
                "   AND status = 'pendente'", (dados['id_viagem'],))
            
            if cursor.fetchone():
                logger.warning(
                    "Pagamento PIX para viagem id=%s já existe.", dados['id_viagem'])
                return jsonify(
                    {'erro': 'Já existe um pagamento PIX pendente para esta viagem!'}), 409
            
            cursor.execute(
                "SELECT id_passageiro, id_motorista, total, status" \
                " FROM viagens WHERE id = %s FOR UPDATE",
                (dados['id_viagem'],))
            
            viagem = cursor.fetchone()
            
            if not viagem:
                logger.warning(
                    "Viagem id=%s não encontrada.", dados['id_viagem'])
                return jsonify({'erro': 'Viagem não encontrada!'}), 404
            
            id_passageiro, id_motorista, total, status = viagem

            if status != 'aguardando_pagamento':
                logger.warning(
                    "Viagem id=%s não está aguardando pagamento.")
                return jsonify(
                    {'erro': 'Viagem não está aguardando pagamento!'}), 409
            
            try:
                total = Decimal(str(total)).quantize(Decimal('0.01'))
            except InvalidOperation:
                logger.warning('Operação monetária inválida.')
                return jsonify({'erro': 'Erro de operação monetária!'}), 400

            cursor.execute(
                'SELECT id FROM passageiros WHERE id = %s',
                (id_passageiro,))
            
            if not cursor.fetchone():
                logger.warning(
                    "Passageiro id=%s não encontrado.", id_passageiro)
                return jsonify({'erro': 'Passageiro não encontrado!'}), 404
            
            cursor.execute(
                'SELECT id FROM motoristas WHERE id = %s', 
                (id_motorista,))
            
            if not cursor.fetchone():
                logger.warning(
                    'Motorista id=%s não encontrado.', id_motorista)
                return jsonify({'erro': 'Motorista não encontrado!'}), 404
            
            cursor.execute(
                "SELECT nome_recebedor, chave_pix, status" \
                "   FROM chave_pix_motorista" \
                "   WHERE id_motorista = %s FOR UPDATE", 
                (id_motorista,))
            
            chave_pix_moto = cursor.fetchone()

            if not chave_pix_moto:
                logger.warning(
                    'Chave PIX de motorista id=%s não encontrada.', id_motorista)
                return jsonify({'erro': 'Chave PIX de motorista não encontrada!'}), 404
            
            nome_recebedor, chave_pix, status = chave_pix_moto

            if status == 'inativa':
                logger.warning(
                    'Chave PIX de motorista id=%s esta inativa.', id_motorista)
                return jsonify({'erro': 'Chave PIX de motorista esta inativa!'}), 409
            
            idempotency_key = (request.headers.get('Idempotency-Key'))
            if not idempotency_key:
                logger.warning('Idempotency-key ausente ao criar pagamento PIX.')
                return jsonify({'erro': 
                    'Idempotency-key ausente. Gere um UUID e envie no header!'}), 400

            try:
                uuid.UUID(idempotency_key)
            except ValueError as erro:
                logger.warning('Idempotency-Key inválida: %s', erro)
                return jsonify(
                    {'erro': 'Idempotency-Key inválida. Use o formato UUID v4!'}), 400

            cursor.execute('''
                SELECT id, qr_code_payload FROM pagamentos_pix
                    WHERE idempotency_key = %s FOR UPDATE''', 
                    (idempotency_key,))
            
            existente = cursor.fetchone()
            if existente:
                logger.info('Pagamentos PIX idempotency replay detectado.')
                return jsonify({
                    'id': existente[0],
                    'pix_copia_e_cola': existente[1]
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
                    (id_viagem, txid, idempotency_key, valor,
                    qr_code_payload, status, liquidado_em, expirado_em, expira_em)
                    VALUES (%s, %s, %s, %s, %s, 'pendente', NULL, NULL, %s)''', 
                    (dados['id_viagem'], txid, idempotency_key,
                    total, qr_code_payload, expira_em))
            
            id_pagamento_pix = cursor.lastrowid

            cursor.execute('''
                INSERT INTO pagamentos
                    (id_passageiro, metodo, moeda, origem, criado_por)
                    VALUES (%s, 'pix', 'BRL', 'passageiro', 'passageiro')''', 
                    (id_pagamento_pix,))

            id_pagamento = cursor.lastrowid
            vencimento = expira_em

            cursor.execute('''
            INSERT INTO movimentacoes_financeiras
                (id_motorista, id_pagamento, idempotency_key, tipo,
                status, natureza, valor, saldo_anterior, saldo_apos, impacto_saldo,
                descricao, tipo_referencia, liquidado_em, data_vencimento) 
                VALUES
                (%s, %s, %s, 'credito', 'pendente', 'entrada', %s, 0, 0,
                'bloqueado', 'Pagamento de viagem via PIX', 'viagem', NULL, %s)''',
                (id_motorista, id_pagamento, idempotency_key, total, vencimento))

            logger.info('Pagamento PIX criado id=%s.', id_pagamento_pix)
            return jsonify({
                'mensagem': 'Pagamento PIX gerado!',
                'id': id_pagamento_pix,
                'pix_copia_e_cola': qr_code_payload,
                'qr_code_url': f'/pagamentos/pix/{id_pagamento_pix}/qrcode'}), 201
    
    except Exception:
        logger.error(
            'Erro inesperado ao criar pagamento PIX.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao criar pagamento PIX!'}), 500



@app4.route('/admin/pagamentos/pix/<int:id_pagamento_pix>/confirmar', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('passageiro', 'admin')
def confirmar_pagamento_pix_admin(id_pagamento_pix):
    try:
        logger.info(
            'Confirmando pagamento PIX id=%s...', id_pagamento_pix)

        with conexao() as cursor:
            cursor.execute('''
                SELECT v.id_passageiro, v.id_motorista, v.status,
                       v.total, p.status, p.id_viagem
                    FROM pagamentos_pix p INNER JOIN viagens v
                    ON v.id = p.id_viagem WHERE p.id = %s FOR UPDATE''',
                    (id_pagamento_pix,))
            
            pagamento = cursor.fetchone()

            if not pagamento:
                logger.warning('Pagamento PIX id=%s não encontrado.', id_pagamento_pix)
                return jsonify({'erro': 'Pagamento PIX não encontrado!'}), 404
            
            id_passageiro, id_motorista, status_viagem, total, status_pix, id_viagem = pagamento
            
            if status_pix != 'pendente':
                logger.warning(
                    'Tentativa de confirmar pagamento PIX não pendente' \
                    ' | id_pagamento_pix=%s | status_atual=%s',
                      id_pagamento_pix, status_pix)
                return jsonify(
                    {'erro': 'Apenas pagamentos PIX pendentes podem ser confirmados!'}
                    ), 409
            
            if status_viagem != 'aguardando_pagamento':
                logger.warning(
                    'Viagem id=%s não está aguardando pagamento.', id_viagem)
                return jsonify({'erro': 'Viagem não está aguardando pagamento!'}), 409
            
            cursor.execute(
                "SELECT id, metodo FROM pagamentos" \
                " WHERE id_passageiro = %s FOR UPDATE", 
                (id_passageiro,))
            
            pagamento = cursor.fetchone()

            if not pagamento:
                logger.warning(
                    'Pagamento PIX id=%s não encontrado.',
                    (id_pagamento_pix,))
                return jsonify({'erro': 'Pagamento PIX não encontrado!'}), 404
            
            id_pagamento, metodo = pagamento

            if metodo != 'pix':
                logger.warning('Pagamento PIX id=%s não é de PIX', id_pagamento_pix)
                return jsonify({'erro': 'Pagamento PIX não é de PIX!'}), 404
            
            cursor.execute(
                "SELECT status FROM movimentacoes_financeiras" \
                "   WHERE id_pagamento = %s FOR UPDATE",
                    (id_pagamento,))
            
            status_mov = cursor.fetchone()

            if not status_mov:
                logger.warning(
                    'Pagamento PIX id=%s não encontrado.', id_pagamento_pix)
                return jsonify({'erro': 'Pagamento PIX não encontrado!'}), 404
            
            if status_mov[0] != 'pendente':
                logger.warning(
                    'Tentativa de confirmar pagamento PIX não pendente' \
                    ' | id_pagamento_pix=%s | status_atual=%s', 
                        (id_pagamento_pix, status_mov[0]))
                return jsonify(
                    {'erro': 'Apenas pagamentos PIX pendentes podem ser confirmados.'}
                    ), 409
            
            cursor.execute(
                "SELECT saldo_disponivel FROM saldos_motoristas" \
                "   WHERE id_motorista = %s FOR UPDATE",
                    (id_motorista,))
            
            saldo_anterior = cursor.fetchone()[0]
            saldo_apos = saldo_anterior + total
            
            cursor.execute(
                "UPDATE pagamentos_pix SET status = 'confirmado'," \
                "   liquidado_em = NOW() WHERE id = %s"
                "   AND status = 'pendente'",
                    (id_pagamento_pix,))
            
            cursor.execute(
                "UPDATE movimentacoes_financeiras SET status = 'confirmada'," \
                "   impacto_saldo = 'disponivel', liquidado_em = NOW()," \
                "   saldo_anterior = %s, saldo_apos = %s " \
                "   WHERE id_pagamento = %s AND status = 'pendente'" \
                "   AND data_vencimento >= NOW()",
                    (saldo_anterior, saldo_apos, id_pagamento,))
            
            cursor.execute(
                "UPDATE saldos_motoristas SET saldo_disponivel = saldo_disponivel + %s " \
                "   WHERE id_motorista = %s", (total, id_motorista))

            cursor.execute(
                "UPDATE viagens SET status = 'finalizada'" \
                "   WHERE id = %s AND status = 'aguardando_pagamento'",
                    (id_viagem,))
            
            logger.info(
                'EVENT=PIX_CONFIRMED viagem=%s id_pagamento_pix=%s.', 
                id_viagem, id_pagamento_pix)
            return '', 204
    
    except Exception:
        logger.error('Erro inesperado ao confirmar pagamento PIX.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao confirmar pagamento PIX!'}), 500


@app4.route('/admin/pagamentos/pix/<int:id_pagamento_pix>/expirar', methods=['PATCH'])
@limiter.limit('100 per hour')
@rota_protegida('admin')
def expirar_pagamento_pix_admin(id_pagamento_pix):
    try:
        logger.info(
            'Admin solicitando expiração do pagamento PIX id=%s', id_pagamento_pix)
        
        with conexao() as cursor:
            cursor.execute(
            "SELECT v.id_passageiro, p.status FROM viagens v" \
            "   INNER JOIN pagamentos_pix p ON v.id = p.id_viagem" \
            "   WHERE id = %s FOR UPDATE",
                (id_pagamento_pix,))
            
            pagamento_pix = cursor.fetchone()

            if not pagamento_pix:
                logger.warning('Pagamento PIX id=%s não encontrado.', id_pagamento_pix)
                return jsonify({'erro': 'Pagamento PIX não encontrado!'}), 404
            
            id_passageiro, status_pagamento_pix = pagamento_pix

            if status_pagamento_pix[0] != 'pendente':
                logger.warning(
                    'Tentativa de expirar pagamento não pendente' \
                    ' | id_pagamento_pix=%s | status_atual=%s.', 
                    id_pagamento_pix, status_pagamento_pix[0])
                return jsonify(
                    {'erro': 'Apenas pagamentos com status PENDENTE podem ser expirados!'}
                    ), 409
            
            cursor.execute(
                "SELECT id, metodo FROM pagamentos" \
                "   WHERE id_passageiro = %s FOR UPDATE",
                    (id_passageiro,))
            
            pagamento = cursor.fetchone()
 
            if not pagamento:
                logger.warning(
                    'Pagamento PIX id=%s não encontrado.', id_pagamento_pix)
                return jsonify({'erro': 'Pagamento PIX não encontrado!'}), 404
            
            id_pagamento, metodo = pagamento

            if metodo != 'pix':
                logger.warning('Pagamento id=%s não é de PIX.', id_pagamento_pix)
                return jsonify({'erro': 'Pagamento não é de PIX!'}), 409
            
            cursor.execute(
                "SELECT status FROM movimentacoes_financeiras" \
                "   WHERE id_pagamento = %s FOR UPDATE", (id_pagamento,))
            
            status_mov = cursor.fetchone()

            if not status_mov:
                logger.warning(
                    'Pagamento PIX id=%s não encontrado.', id_pagamento)
                return jsonify({'erro': 'Pagamento PIX não encontrado!'}), 404
            
            if status_mov[0] != 'pendente':
                logger.warning(
                    'Tentativa de expirar pagamento não pendente' \
                    ' | id_pagamento_pix=%s | status_atual=%s', 
                    (id_pagamento_pix, status_mov))

            cursor.execute(
                "UPDATE pagamentos_pix SET status = 'expirado'," \
                "   expirado_em = NOW() WHERE id = %s AND status = 'pendente'",
                    (id_pagamento_pix,))
            
            cursor.execute(
                "UPDATE movimentacoes_financeiras SET status = 'expirada'" \
                "   WHERE id_pagamento = %s AND status = 'pendente'",
                    (id_pagamento,))
        
            logger.info('Pagamento PIX id=%s expirado com sucesso.', id_pagamento_pix)
            return '', 204
    
    except Exception:
        logger.error('Erro inesperado ao expirar pagamento PIX.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao expirar pagamento PIX!'}), 500


register_erro_handlers(app4)


init_request_tracing(app1, app2, app3, app4)
            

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


