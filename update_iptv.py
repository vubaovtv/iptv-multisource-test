name: Update IPTV Multi-Source

on:
  schedule:
    # Tự động chạy mỗi 6 tiếng (01:00, 07:00, 13:00, 19:00 giờ Việt Nam)
    - cron: '0 0,6,12,18 * * *'
  workflow_dispatch:

permissions:
  contents: write

jobs:
  update-playlist:
    runs-on: ubuntu-latest

    steps:
      - name: Checkout repository
        uses: actions/checkout@v4

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'

      - name: Install dependencies
        run: pip install requests

      - name: Set Timezone to Vietnam (ICT)
        run: sudo timedatectl set-timezone Asia/Ho_Chi_Minh

      - name: Run IPTV multi-source updater
        run: python update_iptv.py

      - name: Commit & push http-iptv.m3u
        run: |
          git config user.name "github-actions[bot]"
          git config user.email "41898282+github-actions[bot]@users.noreply.github.com"
          git add http-iptv.m3u
          if git diff --cached --quiet; then
            echo "Everything up-to-date"
          else
            git commit -m "Auto-update IPTV ($(date '+%d/%m/%Y %H:%M ICT'))"
            git push
          fi
