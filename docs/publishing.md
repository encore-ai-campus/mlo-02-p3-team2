# 공식 제출 저장소 운영

공식 제출 저장소는 [encore-ai-campus/mlo-02-p3-team2](https://github.com/encore-ai-campus/mlo-02-p3-team2)입니다. 팀 개발 저장소의 최종 README·소스·검증 결과·도식을 제출본으로 구성했습니다.

## 저장소와 검증

```powershell
git clone https://github.com/encore-ai-campus/mlo-02-p3-team2.git
cd mlo-02-p3-team2
python -m pip install -r requirements-verification.txt
python -m unittest discover -s tests -v
python tools/verify_package.py
```

검사용 의존성과 개별 실습 패키지의 requirements.txt는 용도별로 관리합니다. 입력 데이터·모델 자원·모바일 실행 환경은 [소스 안내](source-map.md)에 정리했습니다.

## 변경 반영

공식 제출본의 후속 수정은 최신 main을 받은 뒤 필요한 파일을 수정하고 커밋합니다. README의 도식 문구를 바꿀 때는 해당 PNG와 SVG를 함께 갱신합니다.

```powershell
git pull --ff-only origin main
git status --short
# 수정 파일과 도식을 확인한 뒤 진행합니다.
python tools/verify_package.py
git add README.md docs evidence assets mobile experiments server tests tools .gitignore .gitattributes requirements-verification.txt
git commit -m "docs: update team project submission"
git push origin main
```

## 제출 자료 확인

- README의 전체 아키텍처·MediaPipe 처리·지연 이벤트·ERD 도식
- 신경호·이종연·김형준의 담당 역할과 협업 흐름
- 모바일·실습 소스와 서버 배포 보고
- 학습·회귀·복구·조회 최적화의 근거 파일
- [최종 제출 구성과 검증 기록](../evidence/final-submission.json)
