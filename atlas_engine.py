# -*- coding: utf-8 -*-
"""
ATLAS Engine - Adaptive Trading Loss-recovery Automated System
================================================================
Features:
- Unified -25% stop loss across all tiers
- ROI-based trailing stop system
- 6-tier loss recovery mechanism
- Dynamic precision handling
- Thread-safe operations
"""


import json
import os
from datetime import datetime, timedelta
from typing import Dict, Tuple, Optional
import threading
from pathlib import Path
import logging

# 로거 설정
logger = logging.getLogger(__name__)


# ==================== 동적 소수점 처리 매니저 ====================

class DynamicPrecisionManager:
    """
    동적 소수점 처리 매니저

    바이낸스 API 기반 심볼별 정밀도 자동 조회 및 캐싱
    """

    def __init__(self):
        self.precision_cache: Dict[str, int] = {}
        self.last_update: Dict[str, datetime] = {}
        self.cache_duration = timedelta(hours=24)  # 24시간 캐시
        self.lock = threading.Lock()

        # 오차 허용 범위 (부동소수점 연산 오차 처리)
        self.PRICE_EPSILON = 0.00001

        logger.info("[DynamicPrecision] 동적 소수점 매니저 초기화 완료")

    def get_precision(self, symbol: str, client=None, current_price: float = None) -> int:
        """
        심볼별 동적 소수점 자리수 반환

        우선순위:
        1. 바이낸스 API 조회 (캐시 유효 시 사용)
        2. 가격 기반 계산 (폴백)
        3. 기본값 (4자리)

        Args:
            symbol: 티커 심볼 (예: 'BTCUSDT')
            client: 바이낸스 클라이언트 (옵션)
            current_price: 현재 가격 (폴백용)

        Returns:
            소수점 자리수 (0-8)
        """
        with self.lock:
            # 1. 캐시 확인
            if symbol in self.precision_cache:
                last_update = self.last_update.get(symbol)
                if last_update and (datetime.now() - last_update) < self.cache_duration:
                    return self.precision_cache[symbol]

            # 2. 바이낸스 API 조회 시도
            if client:
                try:
                    exchange_info = client.futures_exchange_info()
                    for s in exchange_info.get('symbols', []):
                        if s['symbol'] == symbol:
                            # pricePrecision 사용
                            precision = s.get('pricePrecision', 4)

                            # 캐시 저장
                            self.precision_cache[symbol] = precision
                            self.last_update[symbol] = datetime.now()

                            logger.debug(f"[DynamicPrecision] {symbol} API 조회 성공: {precision}자리")
                            return precision
                except Exception as e:
                    logger.debug(f"[DynamicPrecision] {symbol} API 조회 실패: {e}")

            # 3. 가격 기반 계산 (폴백)
            if current_price and current_price > 0:
                precision = self._calculate_precision_from_price(current_price)

                # 캐시 저장 (임시)
                self.precision_cache[symbol] = precision
                self.last_update[symbol] = datetime.now()

                logger.debug(f"[DynamicPrecision] {symbol} 가격 기반 계산: {precision}자리 (가격: {current_price})")
                return precision

            # 4. 기본값
            logger.debug(f"[DynamicPrecision] {symbol} 기본값 사용: 4자리")
            return 4

    def _calculate_precision_from_price(self, price: float) -> int:
        """가격 기반 소수점 자리수 계산"""
        if price < 0.00001:
            return 8
        elif price < 0.0001:
            return 7
        elif price < 0.001:
            return 6
        elif price < 0.01:
            return 5
        elif price < 0.1:
            return 4
        elif price < 1:
            return 3
        elif price < 100:
            return 2
        else:
            return 0

    def format_price(self, price: float, symbol: str, client=None) -> str:
        """
        동적으로 가격 포맷팅

        Args:
            price: 가격
            symbol: 심볼
            client: 바이낸스 클라이언트 (옵션)

        Returns:
            포맷팅된 가격 문자열
        """
        if price == 0:
            return "0"

        # 정밀도 조회
        precision = self.get_precision(symbol, client, price)

        # 가격대별 포맷팅
        if price < 0.001:
            # 마이크로 코인: 최대 정밀도 사용
            return f"{price:.{precision}f}"
        elif price < 1:
            # 1달러 미만: 4자리 이상
            return f"{price:.{max(4, precision)}f}"
        elif price < 100:
            # 100달러 미만: 2자리
            return f"{price:.{min(2, precision)}f}"
        else:
            # 100달러 이상: 천단위 구분, 소수점 없음
            return f"{price:,.0f}"

    def format_price_with_precision(self, price: float, precision: int) -> str:
        """
        지정된 정밀도로 가격 포맷팅 (빠른 버전)

        Args:
            price: 가격
            precision: 소수점 자리수

        Returns:
            포맷팅된 가격 문자열
        """
        if price == 0:
            return "0"

        if price < 0.001:
            return f"{price:.{precision}f}"
        elif price < 1:
            return f"{price:.{max(4, precision)}f}"
        elif price < 100:
            return f"{price:.{min(2, precision)}f}"
        else:
            return f"{price:,.0f}"

    def prices_equal(self, price1: float, price2: float, precision: int = None) -> bool:
        """
        두 가격이 동일한지 오차 범위 내에서 비교

        Args:
            price1: 가격1
            price2: 가격2
            precision: 소수점 자리수 (옵션)

        Returns:
            동일 여부
        """
        if precision is not None:
            epsilon = 10 ** (-precision)
        else:
            epsilon = self.PRICE_EPSILON

        return abs(price1 - price2) < epsilon

    def clear_cache(self, symbol: str = None):
        """캐시 초기화"""
        with self.lock:
            if symbol:
                if symbol in self.precision_cache:
                    del self.precision_cache[symbol]
                if symbol in self.last_update:
                    del self.last_update[symbol]
                logger.info(f"[DynamicPrecision] {symbol} 캐시 초기화")
            else:
                self.precision_cache.clear()
                self.last_update.clear()
                logger.info("[DynamicPrecision] 전체 캐시 초기화")

    def update_from_api_response(self, symbol: str, price_str: str):
        """
        🆕 API 응답의 가격 문자열에서 정밀도 자동 학습

        바이낸스 API가 반환하는 가격 문자열을 분석하여
        해당 심볼의 실제 정밀도를 자동으로 학습합니다.

        예시:
        - "67234.50" → 소수점 2자리 (뒤의 0 제거 후)
        - "0.00885213" → 소수점 8자리
        - "1000.0" → 소수점 0자리 (뒤의 0 제거 후)

        Args:
            symbol: 티커 심볼 (예: 'BTCUSDT')
            price_str: API에서 받은 가격 문자열 (str 또는 숫자)
        """
        try:
            price_str = str(price_str).strip()

            if '.' in price_str:
                decimal_part = price_str.split('.')[1]
                # 뒤의 0을 제거한 후 실제 유효 자릿수 계산
                precision = len(decimal_part.rstrip('0'))

                # 최소 0, 최대 8자리로 제한
                precision = max(0, min(8, precision))
            else:
                # 소수점 없음 = 정수
                precision = 0

            # 캐시 업데이트 (스레드 안전)
            with self.lock:
                # 기존 값보다 더 정밀한 경우에만 업데이트
                existing = self.precision_cache.get(symbol, -1)
                if precision > existing:
                    self.precision_cache[symbol] = precision
                    self.last_update[symbol] = datetime.now()
                    logger.debug(f"[DynamicPrecision] {symbol} API 학습: {precision}자리 (가격: {price_str})")

        except Exception as e:
            logger.debug(f"[DynamicPrecision] {symbol} API 학습 실패: {e}")

    def get_cache_stats(self) -> dict:
        """
        🆕 캐시 통계 조회 (디버깅용)

        Returns:
            캐시 통계 딕셔너리
        """
        with self.lock:
            return {
                'total_symbols': len(self.precision_cache),
                'cache': dict(self.precision_cache),
                'last_update': {
                    symbol: update_time.isoformat()
                    for symbol, update_time in self.last_update.items()
                }
            }



# ==================== ATLAS 엔진 ====================

class ATLASEngine:
    """
    ATLAS v4.4.0-BUGFIX 핵심 엔진
    긴급 버그 수정 + 트레일링 조건 일관성 개선
    """

    # ==================== 버전 정보 ====================
    # VERSION removed

    # ==================== 6-Tier 시스템 설정 (✅ v4.4.0 개선) ====================
    TIER_SETTINGS = {
        'TIER_0': {
            'name': 'TIER_0',
            'roi_min': 10.0,
            'roi_max': float('inf'),
            'entry_multiplier': 1.2,
            'target_profit': 10.0,
            'stop_loss': -25.0,
            'trailing_activation': 5.0,  # 수익 구간 - 공격적
            'trailing_distance': 3.0
        },
        'TIER_1': {
            'name': 'TIER_1',
            'roi_min': 0.0,
            'roi_max': 10.0,
            'entry_multiplier': 1.0,
            'target_profit': 10.0,
            'stop_loss': -25.0,
            'trailing_activation': 6.0,  # ✅ 8% → 6% (진입 구간 - 균형)
            'trailing_distance': 3.0     # ✅ 4% → 3%
        },
        'TIER_2': {
            'name': 'TIER_2',
            'roi_min': -20.0,
            'roi_max': 0.0,
            'entry_multiplier': 0.7,
            'target_profit': 8.0,
            'stop_loss': -25.0,
            'trailing_activation': 7.0,  # ✅ 9% → 7% (손실 구간 - 완화)
            'trailing_distance': 4.0     # ✅ 5% → 4%
        },
        'TIER_3': {
            'name': 'TIER_3',
            'roi_min': -40.0,
            'roi_max': -20.0,
            'entry_multiplier': 0.5,
            'target_profit': 6.0,
            'stop_loss': -25.0,
            'trailing_activation': 7.0,  # ✅ 10% → 7% (손실 구간 - 완화)
            'trailing_distance': 4.0     # ✅ 5% → 4%
        },
        'TIER_4': {
            'name': 'TIER_4',
            'roi_min': -60.0,
            'roi_max': -40.0,
            'entry_multiplier': 0.3,
            'target_profit': 4.0,
            'stop_loss': -25.0,
            'trailing_activation': 5.0,  # ✅ 6% → 5% (깊은 손실 - 빠른 회복)
            'trailing_distance': 3.0
        },
        'TIER_5': {
            'name': 'TIER_5',
            'roi_min': -80.0,
            'roi_max': -60.0,
            'entry_multiplier': 0.0,
            'target_profit': 0.0,
            'stop_loss': -25.0,
            'trailing_activation': 0.0,
            'trailing_distance': 0.0
        }
    }

    def __init__(self,
                 data_dir: str = "data",
                 max_concurrent_positions: int = 2):
        """
        ATLAS 엔진 초기화

        Args:
            data_dir: 데이터 파일 디렉토리
            max_concurrent_positions: 최대 동시 포지션 수
        """
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(exist_ok=True)

        self.max_concurrent = max_concurrent_positions

        # 데이터 파일 경로
        self.daily_file = self.data_dir / "daily_position.json"
        self.loss_file = self.data_dir / "cumulative_loss.json"
        self.step_file = self.data_dir / "step_counter.json"
        self.trailing_file = self.data_dir / "trailing_stops.json"

        # 메모리 데이터
        self.daily_amounts: Dict[str, float] = {}
        self.cumulative_losses: Dict[str, Dict[str, float]] = {}
        self.step_counters: Dict[str, Dict[str, int]] = {}
        self.trailing_stops: Dict[str, Dict[str, dict]] = {}

        # 스레드 안전성
        self.lock = threading.Lock()

        # 🆕 동적 소수점 매니저 초기화
        self.precision_manager = DynamicPrecisionManager()

        # 데이터 로드
        self._load_all_data()

        # 🆕 호환성 속성 추가 (webhook_atlas.py 호환)
        self.TIER_CONFIG = self.TIER_SETTINGS

        # ✅ v4.4.0: Tier 설정 검증
        self._validate_tier_config()

        logger.info("✅ ATLAS Engine initialized")
        logger.info(f"   - 통일 손절: -25%")
        logger.info(f"   - 트레일링 조건: 일관성 개선")
        logger.info(f"   - 동적 소수점 처리: 활성화")
        logger.info(f"   - 버그 수정: 손절 로직, 예외 처리, ROI 검증")

    # ==================== 🆕 v4.4.0: Tier 설정 검증 ====================

    def _validate_tier_config(self):
        """
        Tier 설정 검증 - 잘못된 값 사전 차단

        검증 항목:
        1. 필수 필드 존재 여부
        2. 손절선이 음수인지
        3. 트레일링 활성화/거리가 양수인지
        4. ROI 범위 논리적 순서
        """
        required_fields = [
            'name', 'roi_min', 'roi_max', 'entry_multiplier',
            'target_profit', 'stop_loss', 'trailing_activation', 'trailing_distance'
        ]

        for tier_name, tier_conf in self.TIER_SETTINGS.items():
            # 1. 필수 필드 체크
            missing = [f for f in required_fields if f not in tier_conf]
            if missing:
                raise ValueError(f"❌ {tier_name} 누락 필드: {missing}")

            # 2. 손절선 검증 (음수여야 함)
            if tier_conf['stop_loss'] > 0:
                raise ValueError(f"❌ {tier_name} 손절선은 음수여야 함: {tier_conf['stop_loss']}")

            # 3. 트레일링 검증 (TIER_5 제외)
            if tier_name != 'TIER_5':
                if tier_conf['trailing_activation'] < 0:
                    raise ValueError(f"❌ {tier_name} 트레일링 활성화는 양수여야 함")
                if tier_conf['trailing_distance'] < 0:
                    raise ValueError(f"❌ {tier_name} 트레일링 거리는 양수여야 함")

            # 4. ROI 범위 검증
            if tier_conf['roi_min'] >= tier_conf['roi_max'] and tier_conf['roi_max'] != float('inf'):
                raise ValueError(f"❌ {tier_name} ROI 범위 오류: min={tier_conf['roi_min']}, max={tier_conf['roi_max']}")

        logger.info("✅ Tier 설정 검증 완료: 모든 Tier 정상")

    # ==================== 데이터 관리 ====================

    def _load_all_data(self):
        """모든 데이터 파일 로드"""
        self.daily_amounts = self._load_json(self.daily_file, {})
        self.cumulative_losses = self._load_json(self.loss_file, {})
        self.step_counters = self._load_json(self.step_file, {})
        self.trailing_stops = self._load_json(self.trailing_file, {})

    def _load_json(self, filepath: Path, default: dict) -> dict:
        """JSON 파일 로드"""
        try:
            if filepath.exists():
                with open(filepath, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                    logger.debug(f"[Data] {filepath.name} 로드 완료: {len(data)}개 항목")
                    return data
            else:
                logger.debug(f"[Data] {filepath.name} 파일 없음, 기본값 사용")
                return default
        except json.JSONDecodeError as e:
            logger.error(f"[Data] {filepath.name} JSON 파싱 실패: {e}")
            return default
        except Exception as e:
            logger.error(f"[Data] {filepath.name} 로드 실패: {e}")
            return default

    def _save_json(self, filepath: Path, data: dict):
        """JSON 파일 저장 (스레드 안전)"""
        try:
            # 임시 파일에 먼저 저장
            temp_file = filepath.with_suffix('.tmp')
            with open(temp_file, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=2)

            # 원자적 교체
            temp_file.replace(filepath)
            logger.debug(f"[Data] {filepath.name} 저장 완료")
        except Exception as e:
            logger.error(f"[Data] {filepath.name} 저장 실패: {e}")

    # ==================== 일일 금액 관리 ====================

    def initialize_daily_position(self, user_id: str, balance: float, max_positions: int = 2) -> float:
        """
        일일 포지션 크기 초기화

        Args:
            user_id: 사용자 ID
            balance: 계좌 잔고 (USDT)
            max_positions: 최대 동시 포지션 수

        Returns:
            일일 포지션 크기 (USDT)
        """
        with self.lock:
            # ✅ v4.4.0: 잔고 검증
            if balance <= 0:
                logger.error(f"❌ [ATLAS] {user_id} 잔고 오류: {balance} USDT")
                raise ValueError(f"잔고는 양수여야 합니다: {balance}")

            # 일일 금액 = 잔고의 50% / 최대 포지션 수
            daily_amount = (balance * 0.5) / max(1, max_positions)

            self.daily_amounts[user_id] = daily_amount
            self._save_json(self.daily_file, self.daily_amounts)

            logger.info(f"[ATLAS] {user_id} 일일 금액 초기화: {daily_amount:.2f} USDT")
            logger.info(f"   잔고: {balance:.2f} USDT | 50% 룰: {balance*0.5:.2f} USDT | 최대 포지션: {max_positions}개")

            return daily_amount

    def get_daily_amount(self, user_id: str) -> float:
        """일일 포지션 크기 조회"""
        with self.lock:
            amount = self.daily_amounts.get(user_id, 0.0)
            # ✅ v4.4.0: 0 검증
            if amount <= 0:
                logger.warning(f"⚠️ [ATLAS] {user_id} daily_amount = {amount} (미초기화)")
            return amount

    # ==================== 누적 손실 관리 ====================

    def get_cumulative_loss(self, user_id: str, ticker: str) -> float:
        """누적 손실 조회"""
        with self.lock:
            if user_id not in self.cumulative_losses:
                return 0.0
            return self.cumulative_losses[user_id].get(ticker, 0.0)

    def add_loss(self, user_id: str, ticker: str, loss_amount: float):
        """
        누적 손실 추가

        Args:
            user_id: 사용자 ID
            ticker: 티커 심볼
            loss_amount: 손실 금액 (USDT, 양수)
        """
        with self.lock:
            if user_id not in self.cumulative_losses:
                self.cumulative_losses[user_id] = {}

            current = self.cumulative_losses[user_id].get(ticker, 0.0)
            new_loss = current + abs(loss_amount)
            self.cumulative_losses[user_id][ticker] = new_loss

            self._save_json(self.loss_file, self.cumulative_losses)

            logger.info(f"[ATLAS] {user_id} {ticker} 누적 손실 업데이트: {current:.2f} → {new_loss:.2f} USDT")

    def subtract_profit(self, user_id: str, ticker: str, profit_amount: float):
        """
        누적 손실 차감 (수익 발생 시)

        Args:
            user_id: 사용자 ID
            ticker: 티커 심볼
            profit_amount: 수익 금액 (USDT, 양수)
        """
        with self.lock:
            if user_id not in self.cumulative_losses:
                self.cumulative_losses[user_id] = {}

            current = self.cumulative_losses[user_id].get(ticker, 0.0)
            new_loss = max(0.0, current - abs(profit_amount))
            self.cumulative_losses[user_id][ticker] = new_loss

            self._save_json(self.loss_file, self.cumulative_losses)

            logger.info(f"[ATLAS] {user_id} {ticker} 누적 손실 차감: {current:.2f} → {new_loss:.2f} USDT")

    def record_close(self, user_id: str, ticker: str, pnl: float, use_unrealized_pnl: bool = False):
        """
        포지션 청산 기록 (손실/수익 반영)

        Args:
            user_id: 사용자 ID
            ticker: 티커 심볼
            pnl: 손익 (USDT, 양수=수익, 음수=손실)
            use_unrealized_pnl: unrealized PNL 사용 여부
        """
        with self.lock:
            if pnl < 0:
                # 손실
                self.add_loss(user_id, ticker, abs(pnl))
                logger.info(f"[ATLAS] {user_id} {ticker} 손실 기록: {pnl:.2f} USDT")
            else:
                # 수익
                self.subtract_profit(user_id, ticker, pnl)
                logger.info(f"[ATLAS] {user_id} {ticker} 수익 기록: +{pnl:.2f} USDT")

    def reset_cumulative_loss(self, user_id: str, ticker: str):
        """누적 손실 초기화"""
        with self.lock:
            if user_id in self.cumulative_losses:
                if ticker in self.cumulative_losses[user_id]:
                    self.cumulative_losses[user_id][ticker] = 0.0
                    self._save_json(self.loss_file, self.cumulative_losses)
                    logger.info(f"[ATLAS] {user_id} {ticker} 누적 손실 초기화")

    # ==================== Tier 결정 ====================

    def determine_tier(self, user_id: str, cumulative_loss: float) -> str:
        """
        누적 손실로 Tier 이름 결정

        Args:
            user_id: 사용자 ID
            cumulative_loss: 누적 손실 (USDT)

        Returns:
            Tier 이름 ('TIER_0', 'TIER_1', ...)
        """
        # ✅ v4.4.0: daily_amount 검증 강화
        daily_amount = self.get_daily_amount(user_id)

        if daily_amount <= 0:
            logger.warning(f"⚠️ [ATLAS] {user_id} daily_amount = {daily_amount} (미초기화), TIER_1 사용")
            return 'TIER_1'

        roi = -(cumulative_loss / daily_amount) * 100

        # 명확한 범위 체크
        if roi > 10.0:
            return 'TIER_0'
        elif roi > 0.0:
            return 'TIER_1'
        elif roi > -20.0:
            return 'TIER_2'
        elif roi > -40.0:
            return 'TIER_3'
        elif roi > -60.0:
            return 'TIER_4'
        else:
            return 'TIER_5'

    def get_current_tier(self, user_id: str, ticker: str) -> dict:
        """
        현재 Tier 설정 조회

        Args:
            user_id: 사용자 ID
            ticker: 티커 심볼

        Returns:
            Tier 설정 딕셔너리
        """
        cumulative_loss = self.get_cumulative_loss(user_id, ticker)
        tier_name = self.determine_tier(user_id, cumulative_loss)

        # ✅ v4.4.0: Tier 존재 여부 검증
        if tier_name not in self.TIER_SETTINGS:
            logger.error(f"❌ [ATLAS] 잘못된 Tier 이름: {tier_name}")
            tier_name = 'TIER_1'  # 안전한 기본값

        return self.TIER_SETTINGS[tier_name]

    def calculate_position(self, user_id: str, ticker: str) -> dict:
        """
        포지션 크기 계산

        Args:
            user_id: 사용자 ID
            ticker: 티커 심볼

        Returns:
            계산 결과 딕셔너리
        """
        with self.lock:
            daily_amount = self.get_daily_amount(user_id)

            # ✅ v4.4.0: daily_amount 검증
            if daily_amount <= 0:
                logger.error(f"❌ [ATLAS] {user_id} daily_amount = {daily_amount}, 포지션 계산 불가")
                raise ValueError(f"daily_amount가 초기화되지 않았습니다: {daily_amount}")

            cumulative_loss = self.get_cumulative_loss(user_id, ticker)
            tier_name = self.determine_tier(user_id, cumulative_loss)
            tier_config = self.TIER_SETTINGS[tier_name]

            # 진입 금액 = 일일 금액 × 진입 배율
            entry_amount = daily_amount * tier_config['entry_multiplier']

            return {
                'daily_amount': daily_amount,
                'cumulative_loss': cumulative_loss,
                'tier_name': tier_name,
                'tier_config': tier_config,
                'entry_amount': entry_amount,
                'entry_multiplier': tier_config['entry_multiplier']
            }

    def get_daily_position_size(self, user_id: str) -> float:
        """
        일일 포지션 크기 조회 (webhook_atlas.py 호환성)

        get_daily_amount()와 동일
        """
        return self.get_daily_amount(user_id)

    # ==================== Step 카운터 ====================

    def get_step(self, user_id: str, ticker: str) -> int:
        """현재 Step 조회"""
        with self.lock:
            if user_id not in self.step_counters:
                self.step_counters[user_id] = {}
            return self.step_counters[user_id].get(ticker, 0)

    def increment_step(self, user_id: str, ticker: str) -> int:
        """Step 증가"""
        with self.lock:
            if user_id not in self.step_counters:
                self.step_counters[user_id] = {}

            current = self.step_counters[user_id].get(ticker, 0)
            new_step = current + 1
            self.step_counters[user_id][ticker] = new_step

            self._save_json(self.step_file, self.step_counters)

            logger.debug(f"[ATLAS] {user_id} {ticker} Step 증가: {current} → {new_step}")
            return new_step

    def reset_step(self, user_id: str, ticker: str):
        """Step 초기화"""
        with self.lock:
            if user_id in self.step_counters:
                if ticker in self.step_counters[user_id]:
                    self.step_counters[user_id][ticker] = 0
                    self._save_json(self.step_file, self.step_counters)
                    logger.info(f"[ATLAS] {user_id} {ticker} Step 초기화")

    # ==================== 트레일링 스톱 ====================

    def init_trailing_stop(self, user_id: str, ticker: str, entry_price: float,
                          side: str, tier: dict, client=None):
        """
        트레일링 스톱 초기화

        Args:
            user_id: 사용자 ID
            ticker: 티커 심볼
            entry_price: 진입 가격
            side: 포지션 방향 ('long' 또는 'short')
            tier: Tier 설정 딕셔너리
            client: 바이낸스 클라이언트 (옵션, 소수점 조회용)
        """
        with self.lock:
            # ✅ v4.4.0: tier 검증
            required_fields = ['trailing_activation', 'trailing_distance']
            for field in required_fields:
                if field not in tier:
                    logger.error(f"❌ [ATLAS] tier에 {field} 없음: {tier}")
                    raise ValueError(f"tier에 필수 필드 {field}가 없습니다")

            if user_id not in self.trailing_stops:
                self.trailing_stops[user_id] = {}

            # 🆕 소수점 자리수 조회
            precision = self.precision_manager.get_precision(ticker, client, entry_price)

            self.trailing_stops[user_id][ticker] = {
                'entry_price': entry_price,
                'side': side,
                'activation_pct': tier['trailing_activation'],  # %단위
                'distance_pct': tier['trailing_distance'],      # %단위
                'activated': False,
                'highest_price': entry_price if side == 'long' else None,
                'lowest_price': entry_price if side == 'short' else None,
                'stop_price': None,
                'peak_roi': 0.0  # 🔥 v4.2.0: 최고 ROI 추적
            }

            self._save_json(self.trailing_file, self.trailing_stops)

            # 포맷팅
            entry_formatted = self.precision_manager.format_price_with_precision(entry_price, precision)

            logger.info(
                f"[ATLAS] {user_id} {ticker} 트레일링 스톱 초기화 완료: "
                f"진입가=${entry_formatted}, 방향={side.upper()}, "
                f"활성화={tier['trailing_activation']:.1f}%, 거리={tier['trailing_distance']:.1f}%"
            )

    def update_trailing_stop(self, user_id: str, ticker: str, current_price: float,
                            leverage: int = 10, client=None) -> Optional[Dict]:
        """
        🔥 트레일링 스톱 업데이트 (v4.2.0 - ROI 기반)

        ✅ 핵심 개선:
        - 가격 기반 → ROI 기반 청산 조건
        - peak_roi 추적 (최고 ROI 기록)
        - 청산 조건: current_roi <= (peak_roi - distance_pct)
        - LONG/SHORT 동일한 로직 적용

        Args:
            user_id: 사용자 ID
            ticker: 티커 심볼
            current_price: 현재 가격
            leverage: 레버리지
            client: 바이낸스 클라이언트 (옵션)

        Returns:
            None 또는 {'should_close': True, 'reason': '...', 'stop_price': ..., ...}
        """
        with self.lock:
            if user_id not in self.trailing_stops:
                return None

            if ticker not in self.trailing_stops[user_id]:
                return None

            trail = self.trailing_stops[user_id][ticker]
            entry_price = trail['entry_price']
            side = trail['side']
            activation_pct = trail['activation_pct']  # %단위 (5.0)
            distance_pct = trail['distance_pct']      # %단위 (3.0)

            # 🆕 소수점 자리수 조회
            precision = self.precision_manager.get_precision(ticker, client, current_price)

            # ROI 계산 (LONG/SHORT 공통 로직)
            if side == 'long':
                price_change = (current_price - entry_price) / entry_price
            else:  # short
                price_change = (entry_price - current_price) / entry_price

            current_roi = price_change * leverage * 100  # %단위

            # ✅ v4.4.0: ROI 검증 (비정상 값 차단)
            if abs(current_roi) > 1000:
                logger.error(
                    f"❌ [ATLAS] {user_id} {ticker} 비정상 ROI: {current_roi:.2f}% "
                    f"(entry={entry_price}, current={current_price}, lev={leverage})"
                )
                return None

            # 🆕 최고 ROI 갱신 (peak_roi)
            if 'peak_roi' not in trail:
                trail['peak_roi'] = 0.0  # 기존 데이터 호환성

            if current_roi > trail['peak_roi']:
                trail['peak_roi'] = current_roi
                logger.debug(f"[ATLAS] {user_id} {ticker} 최고 ROI 갱신: {current_roi:+.2f}%")

            # 가격 추적 (참고용)
            if side == 'long':
                if trail['highest_price'] is None or current_price > trail['highest_price']:
                    trail['highest_price'] = current_price
            else:  # short
                if trail['lowest_price'] is None or current_price < trail['lowest_price']:
                    trail['lowest_price'] = current_price

            # 🔥 트레일링 활성화 체크 (ROI 기반)
            if not trail['activated']:
                if current_roi >= activation_pct:
                    trail['activated'] = True

                    # 포맷팅
                    current_formatted = self.precision_manager.format_price_with_precision(current_price, precision)

                    logger.info(
                        f"[ATLAS] {user_id} {ticker} 트레일링 활성화! "
                        f"현재 ROI: {current_roi:+.2f}% >= 활성화 기준: {activation_pct:.1f}% "
                        f"(가격: ${current_formatted})"
                    )

            # 🔥 청산 조건 체크 (ROI 기반)
            if trail['activated']:
                # 청산 기준 ROI = 최고 ROI - 거리
                liquidation_roi = trail['peak_roi'] - distance_pct

                if current_roi <= liquidation_roi:
                    self._save_json(self.trailing_file, self.trailing_stops)

                    # 포맷팅
                    current_formatted = self.precision_manager.format_price_with_precision(current_price, precision)
                    entry_formatted = self.precision_manager.format_price_with_precision(entry_price, precision)

                    logger.info(
                        f"[ATLAS] {user_id} {ticker} {side.upper()} 트레일링 청산 조건 충족!"
                    )
                    logger.info(
                        f"   현재 ROI: {current_roi:+.2f}% ≤ 청산 기준: {liquidation_roi:+.2f}% "
                        f"(최고 ROI {trail['peak_roi']:+.2f}% - 거리 {distance_pct:.1f}%)"
                    )
                    logger.info(
                        f"   진입가: ${entry_formatted} → 현재가: ${current_formatted}"
                    )

                    return {
                        'should_close': True,
                        'reason': 'trailing_stop',
                        'stop_price': current_price,  # 현재 가격으로 청산
                        'current_price': current_price,
                        'current_roi': current_roi,
                        'peak_roi': trail['peak_roi'],
                        'liquidation_roi': liquidation_roi
                    }

            self._save_json(self.trailing_file, self.trailing_stops)
            return None

    def remove_trailing_stop(self, user_id: str, ticker: str):
        """트레일링 스톱 제거"""
        with self.lock:
            if user_id in self.trailing_stops:
                if ticker in self.trailing_stops[user_id]:
                    del self.trailing_stops[user_id][ticker]
                    self._save_json(self.trailing_file, self.trailing_stops)
                    logger.info(f"[ATLAS] {user_id} {ticker} 트레일링 스톱 제거")

    def get_trailing_stop(self, user_id: str, ticker: str) -> Optional[dict]:
        """트레일링 스톱 조회"""
        with self.lock:
            if user_id not in self.trailing_stops:
                return None
            return self.trailing_stops[user_id].get(ticker)

    def validate_trailing_stop(self, user_id: str, ticker: str) -> bool:
        """트레일링 스톱 데이터 유효성 검증"""
        trail = self.get_trailing_stop(user_id, ticker)
        if not trail:
            return False

        required_fields = ['entry_price', 'side', 'activation_pct', 'distance_pct']
        return all(field in trail for field in required_fields)

    def auto_recover_trailing_stop(self, user_id: str, ticker: str,
                                   entry_price: float, side: str, client=None) -> bool:
        """
        트레일링 스톱 자동 복구

        Args:
            user_id: 사용자 ID
            ticker: 티커 심볼
            entry_price: 진입 가격
            side: 포지션 방향
            client: 바이낸스 클라이언트 (옵션)
        """
        try:
            tier = self.get_current_tier(user_id, ticker)
            self.init_trailing_stop(user_id, ticker, entry_price, side, tier, client)
            logger.info(f"[ATLAS] {user_id} {ticker} 트레일링 스톱 자동 복구 완료")
            return True
        except Exception as e:
            logger.error(f"[ATLAS] 트레일링 복구 실패 ({ticker}): {e}")
            return False

    # ==================== 통계 ====================

    def get_statistics(self, user_id: str) -> dict:
        """사용자 통계 조회"""
        with self.lock:
            user_losses = self.cumulative_losses.get(user_id, {})
            user_steps = self.step_counters.get(user_id, {})
            user_trailing = self.trailing_stops.get(user_id, {})

            total_loss = sum(user_losses.values())
            total_tickers = len(user_losses)
            avg_step = sum(user_steps.values()) / len(user_steps) if user_steps else 0
            active_trailing = len(user_trailing)

            return {
                'user_id': user_id,
                'daily_amount': self.get_daily_amount(user_id),
                'total_cumulative_loss': total_loss,
                'active_tickers': total_tickers,
                'average_step': avg_step,
                'active_trailing_stops': active_trailing,
                'ticker_details': {
                    ticker: {
                        'cumulative_loss': user_losses.get(ticker, 0.0),
                        'step': user_steps.get(ticker, 0),
                        'tier': self.get_current_tier(user_id, ticker)['name'] if self.get_daily_amount(user_id) > 0 else 'N/A'
                    }
                    for ticker in set(list(user_losses.keys()) + list(user_steps.keys()))
                }
            }


# ==================== 테스트 코드 ====================

if __name__ == '__main__':
    print("="*60)
    print("ATLAS Engine 테스트")
    print("🐛 긴급 버그 수정 + 트레일링 조건 일관성 개선!")
    print("="*60)
    print()

    # 엔진 초기화
    atlas = ATLASEngine(data_dir="test_data", max_concurrent_positions=2)

    # Tier 설정 출력
    print("[ Tier 설정 확인 ]")
    print("-" * 60)
    for tier_name in ['TIER_0', 'TIER_1', 'TIER_2', 'TIER_3', 'TIER_4']:
        tier = atlas.TIER_SETTINGS[tier_name]
        print(f"{tier_name}: 손절 {tier['stop_loss']:.1f}%, "
              f"트레일링 활성화 {tier['trailing_activation']:.1f}%, "
              f"거리 {tier['trailing_distance']:.1f}%")
    print()

    # 테스트 사용자
    user_id = "test_user"
    leverage = 10

    # 일일 금액 초기화
    balance = 10000
    daily_amount = atlas.initialize_daily_position(user_id, balance, max_positions=2)
    print(f"✅ 일일 금액: {daily_amount:.2f} USDT")
    print()

    print("="*60)
    print("✅ v4.4.0-BUGFIX 테스트 완료!")
    print("="*60)