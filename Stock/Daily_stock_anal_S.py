# pip install paramiko google-genai
import time
import paramiko
import smtplib
from email.mime.text import MIMEText
from google import genai
from google.genai import types
import yfinance as yf
import requests
import sys
sys.stdout.reconfigure(encoding='utf-8')
sys.stderr.reconfigure(encoding='utf-8')

# 1. 서버 접속 및 PostgreSQL 쿼리 실행
def get_postgres_data():
    host = "192.168.1.33"
    port = 22
    username = "postgres"
    password = "1dlsvmfk)(!@"
    
    print("1. 서버에 접속하여 DB 쿼리를 실행 중입니다...")
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    
    # banner_timeout, timeout, auth_timeout을 추가하여 지연으로 인한 에러 방지
    client.connect(
        host, 
        port=port, 
        username=username, 
        password=password,
        timeout=30,
        banner_timeout=60,
        auth_timeout=30
    )
    
    stdin, stdout, stderr = client.exec_command("psql --csv -P pager=off -f value_engine.sql_see_S")
    result = stdout.read().decode('utf-8')
    err = stderr.read().decode('utf-8')
    if err:
        print("psql 에러:", err)
    client.close()
    
    return result

def get_vix():
    try:
        h = yf.Ticker("^VIX").history(period="5d")
        value = round(float(h["Close"].iloc[-1]), 2)
        when = h.index[-1].strftime("%Y-%m-%d")
        return f"{value} ({when} 종가 기준)"
    except Exception as e:
        return f"확인 불가 (조회 실패: {e})"

def get_fear_greed():
    try:
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                          "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Origin": "https://edition.cnn.com",
            "Referer": "https://edition.cnn.com/markets/fear-and-greed",
        }
        r = requests.get(
            "https://production.dataviz.cnn.io/index/fearandgreed/graphdata",
            headers=headers,
            timeout=15,
        )
        r.raise_for_status()
        fg = r.json()["fear_and_greed"]

        score = round(fg["score"], 1)
        rating = fg["rating"]
        timestamp = fg["timestamp"]

        return f"{score} ({rating}, 기준시각 {timestamp} UTC)"
    except Exception as e:
        return f"확인 불가 (조회 실패: {e})"
        
# 2. 제미나이 데이터 분석 (최신 genai SDK 적용)
def analyze_with_gemini_gems(data):
    print("2. 제미나이(Gems)가 데이터를 분석 중입니다...")
    
    client = genai.Client(api_key="AQ.Ab8...SpoDw")
    
    gems_instruction = """
    당신은 월스트리트 최고의 퀀트 투자 분석가입니다. 
    제공된 데이터베이스 쿼리 결과를 꼼꼼히 분석하여, 투자 가치가 가장 높은 순서로 Top 10 종목을 선정하세요.
    선정시 ROE를 가장 중요한 지표로 사용하고, 필수는 아니나 10년간 꾸준히 ROE가 지속되는지도 확인해주세요.
    추가로 할인율과 CAGR 및 영업이익률도 참고해 주세요.
    기타 쿼리 결과에 나온 지표외에 분석가로서의 미래예측 및 AI 시대에 해당 기업의 경제적 해자가 있는지도 선정에 참고해주세요.

    쿼리 결과는 CSV 형태로 첫줄은 컬럼헤더입니다. 각 컬럼에 대한 설명은 아래와 같습니다.
    ----------------------------------------------------------------------------------------
1. 기본 정보 및 시장 지표 (Basic Info & Market Indicators)
    - code / name / sector: 종목코드, 종목명, 해당 기업이 속한 산업 섹터
    - trade_date / max_date: 기준일(현재 주가 및 최신 재무 데이터 스냅샷 기준일)
    - trade_value_천만: 최근 거래대금 (단위: 1,000만 원)
    - market_cap_백억: 시가총액 (단위: 100억 원)
    - curr_price / close_price: 현재 주가 (종가)
    - change_rate: 전일 대비 주가 등락률(%)
2. 최신 재무 및 수익성 지표 (Latest Financials & Profitability)
    - 매출액_억 / 영업이익_억 / 순부채_억: 가장 최근 스냅샷 기준 재무제표 항목 (단위: 억 원)
    - 영업이익률_pct: 매출액 대비 영업이익 비율(%)
    - psr (Price-to-Sales Ratio): 시가총액을 매출액으로 나눈 값. (매출 대비 주가 수준)
    - pbr / per / roe / dividend_yield: 현재 시점의 PBR, PER, ROE, 배당수익률
    - forward_per / forward_roe: 향후 12개월 예상 순이익 및 자본 기준의 PER, ROE
    - bps / eps: 현재 주당순자산(BPS) 및 주당순이익(EPS)
    - past_eps: 1년 전 시점의 EPS (PEG 계산에 활용)
    - peg (Price/Earnings-to-Growth): PER을 EPS 성장률(최근 1년)로 나눈 값. 낮을수록 이익 성장성 대비 주가가 저평가됨을 의미.
3. 내재가치 및 안전마진 지표 (보수적 시나리오: 최저 ROE & PBR 1 회귀 가정)
   이 그룹은 10년 내 '가장 낮았던 ROE'를 향후 10년간 유지하고, 10년 뒤 PBR이 1배가 된다고 가정한 매우 보수적인 지표입니다.
    - expected_price: 10년 뒤 예상 주가. (현재 BPS * (1 + 최저ROE)^10 * PBR 1배)
    - ep_curr_10 / ep_curr_15: 10년 뒤 예상 주가를 각각 연 10%, 연 15%의 할인율(요구수익률)로 당겨온 현재 적정가치.
    - ep_curr_10_dratio / ep_curr_15_dratio: 현재가 대비 할인율(안전마진). [(10% 또는 15% 할인 적정가치 - 현재가) / 적정가치 * 100]. 값이 클수록 저평가.
    - return_multiple: 10년 뒤 예상 주가가 현재가 대비 몇 배가 되는지를 나타내는 배수.
    - expected_cagr: 10년간 주가 상승의 연평균 복리 수익률(CAGR)에 과거 평균 배당수익률을 더한 총 기대수익률.
4. 내재가치 및 안전마진 지표 (중립 시나리오: 평균 ROE & PBR 1 회귀 가정)
   위 3번 항목과 계산 로직은 동일하나, '최저 ROE' 대신 '과거 10년 평균 ROE(avg_roe_ever)'를 적용한 지표입니다.
    - expected_price_avgroe / epa_curr_10 / epa_curr_15: 평균 ROE를 가정한 10년 뒤 주가와 이를 10%, 15%로 할인한 현재 적정가치.
    - epa_curr_10_dratio / epa_curr_15_dratio: 평균 ROE 가정 시의 안전마진(할인율).
    - return_multiple_avgroe / expected_cagr_avgroe: 평균 ROE 가정 시의 10년 투자 배수 및 총 기대수익률(CAGR).
5. 내재가치 및 안전마진 지표 (역사적 PBR 시나리오: 최저/평균 ROE & 과거 평균 PBR 유지 가정)
   10년 뒤 주가가 PBR 1배가 아닌, 기업 고유의 과거 평균 PBR(최대 3배 한도)로 평가받는다고 가정한 현실적 지표입니다.
    - fep_expected_price / fepa_expected_price_avgroe: 과거 평균 PBR을 적용한 10년 뒤 예상 주가. (최저 ROE 및 평균 ROE 기준)
    - fep_curr_10 / fepa_curr_10 등: 위 예상 주가를 할인율 10%, 15%로 당겨온 현재 적정가.
    - fep_curr_10_dratio / fepa_curr_10_dratio 등: 해당 가치 대비 현재 주가의 안전마진(할인율).
    - fep_expected_cagr / fep_expected_cagr_avgroe: 역사적 PBR 가정 시의 예상 총 복리 수익률(CAGR).
6. 10년 역사적 통계 및 연도별 피벗 데이터 (Historical Trend)
    - min_roe_ever / avg_roe_ever / max_roe_ever: 과거 10년간 기록한 ROE의 최솟값, 평균값, 최댓값.
    - hist_avg_pbr / hist_avg_dividend: 과거 10년간 평균 PBR 및 평균 배당수익률.
    - aaa_roe ~ kkk_roe: 10년전(aaa)부터 현재(kkk)까지 연도별 ROE 추이.
    - aaa_bps ~ kkk_bps: 연도별 BPS 추이 (자본의 축적 과정 과정 확인).
    - aaa_eps ~ kkk_eps: 연도별 EPS 추이 (이익 창출력 확인).
    - aaa_dividend ~ kkk_dividend: 연도별 배당수익률 추이.
    - bbb_eps_ratio ~ kkk_eps_ratio: 연도별 EPS 전년 대비 증감률(YoY 성장률).
    ----------------------------------------------------------------------------------------

    결과는 다음 양식을 지켜주세요:
  
    >> VIX 지수: 수치 (수치반영된시간)
    >> CNN 공포탐욕 지수: 수치 (수치반영된시간) 
   
    RANK_1. [종목명:코드]
    - 선정 이유 (핵심 지표 위주로 2~3줄 요약)
    - 모닝스타 방식의 기업의 경제적 해자: 넓다 / 좁다 / 없다 중 하나 표시
    * 선정된 종목의 아래 지표 표시
    - market_cap_백억 : trade_value_천만 : 영업이익률_pct : 시총대비_매출액_pct : 시총대비_영업이익_pct : 순부채_억 : change_rate : curr_price
       ▶ 지표값 ...
    - dividend_yield : pbr : per : roe : forward_per : forward_roe
       ▶ 지표값 ...
    - psr : peg : min_roe_ever : avg_roe_ever : max_roe_ever : hist_avg_pbr : hist_avg_dividend   
       ▶ 지표값 ...
    - ep_curr_10_dratio : epa_curr_10_dratio : fep_curr_10_dratio : fepa_curr_10_dratio
       ▶ 지표값 ...
    - expected_cagr : expected_cagr_avgroe : fep_expected_cagr : fep_expected_cagr_avgroe
       ▶ 지표값 ...
    - aaa_roe ~ kkk_roe
       ▶ 지표값 ...
    - aaa_bps ~ kkk_bps
       ▶ 지표값 ...
    - aaa_eps ~ kkk_eps
       ▶ 지표값 ...
    - aaa_dividend ~ kkk_dividend
       ▶ 지표값 ...
    RANK_2. ...
    RANK_3. ...
    RANK_4. ...
    RANK_5. ...
    RANK_6. ...
    RANK_7. ...
    RANK_8. ...
    RANK_9. ...
    RANK_10. ...
    """

    vix_info = get_vix()
    fg_info = get_fear_greed()
    print("VIX:", vix_info)
    print("공포탐욕:", fg_info)

    prompt = f"""아래 시장 지표는 코드에서 직접 조회한 값입니다. 양식 상단에 그대로 사용하고, 웹 검색은 하지 마세요.
VIX 지수: {vix_info}
CNN 공포탐욕 지수: {fg_info}

아래 쿼리 결과 데이터를 분석해 주세요:

{data}"""
    
    # 순차적으로 시도할 모델 리스트 (각 모델당 3번씩 시도)
    models_to_try = [
        'gemini-4-hydrogen',
        'gemini-3.8-flash',
        'gemini-3.6-flash',
        'gemini-3.5-flash-lite'
    ]
    max_retries = 3 # 모델당 최대 3번 시도
    
    for model_idx, model_name in enumerate(models_to_try):
        print(f"👉 [{model_idx+1}/{len(models_to_try)}] '{model_name}' 모델로 분석을 시작합니다...")
        
        for attempt in range(max_retries):
            try:
                response = client.models.generate_content(
                    model=model_name,
                    contents=prompt,
                    config=types.GenerateContentConfig(
                        system_instruction=gems_instruction,
                        #tools=[types.Tool(google_search=types.GoogleSearch())],
                    )
                )
                if not response.text:
                    print("prompt_feedback:", response.prompt_feedback)
                    if response.candidates:
                        c = response.candidates[0]
                        print("finish_reason:", c.finish_reason)
                        print("content:", c.content)
                    print("usage:", response.usage_metadata)
                
                result_text = response.text or "(응답이 비어 있습니다)"
                
                # 이메일 상단에 어떤 모델(몇 회차 시도)로 분석되었는지 헤더 추가
                model_header = f">> 🤖 분석 수행 모델: {model_name} (시도 횟수: {attempt+1}/{max_retries})\n"
                return model_header + result_text

            except Exception as e:
                error_msg = str(e)
                # 503(서버 과부하) 또는 429(할당량 초과) 에러인 경우
                if any(err_keyword in error_msg for err_keyword in ["503", "UNAVAILABLE", "429", "RESOURCE_EXHAUSTED"]):
                    if attempt < max_retries - 1:
                        print(f"⚠️ [{model_name}] 서버 과부하 또는 할당량 제한 발생. 60초 후 재시도합니다... ({attempt+1}/{max_retries})")
                        time.sleep(60) # 60초 대기
                    else:
                        print(f"❌ [{model_name}] {max_retries}회 재시도 모두 실패.")
                        if model_idx < len(models_to_try) - 1:
                            next_model = models_to_try[model_idx + 1]
                            print(f"🔄 다음 대체 모델('{next_model}')로 전환하여 계속 시도합니다...")
                else:
                    # 503/429 외의 다른 에러 발생 시 로그 출력 후 다음 모델로 전환
                    print(f"⚠️ [{model_name}] 호출 중 기타 오류 발생: {error_msg}")
                    if model_idx < len(models_to_try) - 1:
                        next_model = models_to_try[model_idx + 1]
                        print(f"🔄 다음 대체 모델('{next_model}')로 전환합니다...")
                    break # 현재 모델의 재시도 루프를 빠져나가 다음 모델로 이동
                    
    # 모든 모델에서 3번씩(총 12번) 실패한 경우
    tried_models = ", ".join(models_to_try)
    raise Exception(f"모든 모델({tried_models})에서 서버 지연 또는 할당량 초과가 계속되어 분석을 실패했습니다.")

# 3. 분석 결과를 이메일로 전송
def send_email(content):
    from datetime import datetime
    print("3. 분석 결과를 이메일로 전송 중입니다...")
    
    sender_email = "gsolcot@gmail.com" 
    receiver_email = "gsolcot@gmail.com" 
    password = "nbexkowbxzywiqwh" 
    
    # 오늘 날짜 생성 (예: 2026-11-07)
    today_str = datetime.now().strftime("%Y-%m-%d")
    
    # UTF-8 인코딩을 명시하여 한글 및 이모지 깨짐/스팸 오분류 방지
    msg = MIMEText(content, 'plain', 'utf-8')
    
    # 제목에 날짜를 포함시켜 다른 날의 메일과 하나로 묶이지 않게 분리
    msg['Subject'] = f"📈 [S]오늘의 Top 10 추천 종목 ({today_str})"
    msg['From'] = sender_email
    msg['To'] = receiver_email
    
    with smtplib.SMTP_SSL('smtp.gmail.com', 465) as server:
        server.login(sender_email, password)
        server.send_message(msg)
        
    print("이메일 전송 성공!")

if __name__ == "__main__":
    try:
        raw_data = get_postgres_data()
        
        if not raw_data.strip():
            print("❌ 쿼리 결과가 비어있습니다. 서버나 쿼리문을 확인해주세요.")
        else:
            analysis_result = analyze_with_gemini_gems(raw_data)
            send_email(analysis_result)
            print("🎉 모든 자동화 작업이 성공적으로 완료되었습니다!")
            
    except Exception as e:
        print(f"❌ 작업 중 오류가 발생했습니다: {e}")


