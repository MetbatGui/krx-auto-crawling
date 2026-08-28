from core.ports.ranking_report_port import RankingReportPort


class FakeRankingReportPort(RankingReportPort):
    """테스트용 Fake 순위표 리포트 포트. 호출 인자를 기록만 하고 항상 성공 반환."""

    def __init__(self):
        self.calls = []

    def update_report(
        self,
        report_date,
        data_map,
        common_stocks,
        previous_rankings,
        streaks,
        high_price_indicators,
    ) -> bool:
        self.calls.append({
            'report_date': report_date,
            'data_map': data_map,
            'common_stocks': common_stocks,
            'previous_rankings': previous_rankings,
            'streaks': streaks,
            'high_price_indicators': high_price_indicators,
        })
        return True
