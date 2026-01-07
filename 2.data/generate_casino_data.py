#!/usr/bin/env python3
"""
Generador de datos simulados de casino con patrones de fraude
"""

import csv
import random
from datetime import datetime, timedelta
import sys

# Configuración
NUM_PLAYERS = 500
NUM_RECORDS = 398000
GAMES = ['slots', 'blackjack', 'roulette', 'poker', 'baccarat', 'craps']
BET_TYPES = ['red', 'black', 'even', 'odd', 'high', 'low', 'specific']

# Jugadores con patrones de fraude
FAST_BETTORS = [f'PLAYER_{i:06d}' for i in range(10)]  # Apuestas rápidas
BONUS_ABUSERS = [f'PLAYER_{i:06d}' for i in range(10, 20)]  # Abuso de bono
COORDINATED_GROUP = [f'PLAYER_{i:06d}' for i in range(20, 30)]  # Grupo coordinado

def generate_casino_data(output_file='casino_transactions.csv'):
    """Generar datos de transacciones de casino"""
    
    print(f"Generando {NUM_RECORDS:,} transacciones de casino...")
    print(f"Jugadores: {NUM_PLAYERS}")
    print(f"Juegos: {', '.join(GAMES)}")
    print()
    
    start_time = datetime(2024, 1, 1, 0, 0, 0)
    
    with open(output_file, 'w', newline='') as f:
        writer = csv.writer(f)
        
        # Encabezados
        writer.writerow([
            'player_id', 'session_id', 'round_id', 'game_name',
            'bet_amount', 'game_variant', 'timestamp', 'event_type',
            'is_fraud', 'fraud_score', 'winnings', 'result'
        ])
        
        session_counter = 0
        round_counter = 0
        
        for record_num in range(NUM_RECORDS):
            # Mostrar progreso
            if (record_num + 1) % 50000 == 0:
                print(f"  {record_num + 1:,}/{NUM_RECORDS:,} registros generados...")
            
            # Seleccionar jugador
            player_id = f'PLAYER_{random.randint(0, NUM_PLAYERS-1):06d}'
            session_id = f'SESSION_{session_counter:08d}'
            round_id = f'ROUND_{round_counter:08d}'
            
            # Incrementar contadores
            if random.random() < 0.1:  # Nueva sesión 10% de las veces
                session_counter += 1
            if random.random() < 0.05:  # Nuevo round 5% de las veces
                round_counter += 1
            
            game_name = random.choice(GAMES)
            bet_amount = round(random.uniform(0.5, 100), 2)
            game_variant = random.choice(BET_TYPES)
            
            # Timestamp con incremento
            timestamp = start_time + timedelta(seconds=record_num // 100)
            timestamp_str = timestamp.strftime('%Y-%m-%dT%H:%M:%SZ')
            
            # Determinar si es fraude
            is_fraud = 0
            fraud_score = 0
            
            # Patrón 1: Apuestas rápidas
            if player_id in FAST_BETTORS:
                is_fraud = 1
                fraud_score = random.uniform(0.7, 0.95)
            
            # Patrón 2: Abuso de bono
            elif player_id in BONUS_ABUSERS:
                if bet_amount < 1.0:  # Apuestas mínimas
                    is_fraud = 1
                    fraud_score = random.uniform(0.6, 0.85)
            
            # Patrón 3: Grupo coordinado
            elif player_id in COORDINATED_GROUP:
                is_fraud = 1
                fraud_score = random.uniform(0.5, 0.75)
            
            # Evento: placement o settlement
            event_type = 'bet_placement' if record_num % 2 == 0 else 'bet_settlement'
            
            # Resultado
            if event_type == 'bet_placement':
                result = 'pending'
                winnings = 0
            else:
                result = random.choice(['win', 'loss', 'push'])
                if result == 'win':
                    winnings = round(bet_amount * random.uniform(1.5, 5), 2)
                elif result == 'loss':
                    winnings = 0
                else:
                    winnings = bet_amount
            
            # Escribir registro
            writer.writerow([
                player_id,
                session_id,
                round_id,
                game_name,
                bet_amount,
                game_variant,
                timestamp_str,
                event_type,
                is_fraud,
                round(fraud_score, 2),
                winnings,
                result
            ])
    
    print()
    print(f"✓ Datos generados exitosamente: {output_file}")
    print(f"  Total de registros: {NUM_RECORDS:,}")
    print(f"  Jugadores únicos: {NUM_PLAYERS}")
    print(f"  Patrones de fraude incluidos:")
    print(f"    - Apuestas rápidas: {len(FAST_BETTORS)} jugadores")
    print(f"    - Abuso de bono: {len(BONUS_ABUSERS)} jugadores")
    print(f"    - Grupo coordinado: {len(COORDINATED_GROUP)} jugadores")

if __name__ == '__main__':
    output_file = 'casino_transactions.csv'
    if len(sys.argv) > 1:
        output_file = sys.argv[1]
    
    generate_casino_data(output_file)
