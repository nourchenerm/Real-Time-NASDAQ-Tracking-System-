@echo off
echo ========================================
echo  DEMARRAGE DASHBOARD STREAMLIT
echo ========================================
echo.

pip install streamlit plotly kafka-python
streamlit run scripts/dashboard.py

pause