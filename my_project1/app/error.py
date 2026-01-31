from flask import jsonify, request
from flask_limiter.errors import RateLimitExceeded
from mysql.connector import errors
from app.log import get_logger


logger = get_logger(__name__)


def tratamento_erro_mysql(erro):
    if isinstance(erro, errors.IntegrityError):
        logger.warning('Violação de integridade ou chave duplicada: %s', erro)
        return jsonify({'erro': 'Violação de integridade ou chave duplicada!'}), 409
    
    if isinstance(erro, errors.DataError):
        logger.warning('Tipo de dado inválido no banco SQL: %s', erro)
        return jsonify({'erro': 'Tipo de dado inválido no banco SQL!'}), 400
    
    if isinstance(erro, errors.OperationalError):
        logger.error('Erro de operação no banco SQL: %s', erro)
        return jsonify({'erro': 'Erro de operação no banco SQL!'}), 500
    
    if isinstance(erro, errors.ProgrammingError):
        logger.error('Erro de uso incorreto do cursor ou SQL inválida: %s', erro)
        return jsonify({'erro': 'Erro de uso incorreto do cursor ou SQL inválida!'}), 500
    
    if isinstance(erro, errors.InterfaceError):
        logger.error('Erro de comunicação com banco SQL: %s', erro)
        return jsonify({'erro': 'Erro de comunicação com banco SQL!'}), 500
    
    if isinstance(erro, errors.NotSupportedError):
        logger.error('Operação SQL não suportada pelo MySQL: %s', erro)
        return jsonify({'erro': 'Operação SQL não suportado pelo MySQL!'}), 500
    
    if isinstance(erro, errors.InternalError):
        logger.critical('Erros internos no banco SQL: %s', erro)
        return jsonify({'erro': 'Erros internos no banco SQL!'}), 500
    
    if isinstance(erro, errors.PoolError):
        logger.critical('Pool de conexões esgotado: %s', erro)
        return jsonify({'erro': 'Serviço temporariamente indisponível!'}), 503
    
    if isinstance(erro, errors.DatabaseError):
        logger.critical('Erro grave no banco SQL: %s', erro)
        return jsonify({'erro': 'Erro grave no banco SQL!'}), 500

    logger.error('Erro inesperado no banco SQL: %s', erro)
    return jsonify({'erro': 'Erro inesperado no banco SQL!'}), 500


def register_erro_handlers(app):
    @app.errorhandler(404)
    def rota_nao_encontrado(erro):
        logger.warning('Rota não encontrada: %s', erro)
        return jsonify({'erro': 'Rota não encontrada!'}), 404
    
    @app.errorhandler(401)
    def rota_nao_autorizado(erro):
        logger.warning('Rota não autorizada: %s', erro)
        return jsonify({'erro': 'Rota não autorizada!'}), 401
    
    @app.errorhandler(RateLimitExceeded)
    def rate_limit_handler(erro):
        logger.warning(
            "RATE LIMIT excedido | IP=%s | rota=%s | erro=%s", 
            request.remote_addr, request.path, erro
        )
        return jsonify({
            'erro': 'Muitas requisições. Tente novamente mais tarde.'
        }), 429
    
    @app.errorhandler(400)
    def dados_inválidos(erro):
        logger.warning('Dados inválidos na rota: %s', erro)
        return jsonify({'erro': 'Dados inválidos na rota!'}), 400
    
    @app.errorhandler(405)
    def metodo_errado(erro):
        logger.warning('Método HTTP não permitido nesta rota: %s', erro)
        return jsonify({'erro': 'Método HTTP não permitido nesta rota!'}), 405
    
    @app.errorhandler(422)
    def logica_errada(erro):
        logger.warning('Dados corretos, mas lógica errada: %s', erro)
        return jsonify({'erro': 'Dados corretos, mas lógica errada!'}), 422
    
    @app.errorhandler(Exception)
    def erro_interno(erro):
        logger.error('Erro inesperado ao acessar rota.', exc_info=True)
        return jsonify({'erro': 'Erro inesperado ao acessar rota!'}), 500
