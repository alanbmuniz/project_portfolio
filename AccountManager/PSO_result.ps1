$userInfo = @()
Import-Module ActiveDirectory
$ExportPath = "C:\ExportPath\...\...\...\ad-ResultPolicy"
$FormatedDate = get-date -Format "yyyy-MM-dd"

Get-ADuser -Filter * | %{
    $sAMAccountName = $null
    $sAMAccountName = $_.sAMAccountName
    $effectivePSO = $null
    $effectivePSO = (Get-ADuser $sAMAccountName -Properties "msDS-ResultantPSO")."msDS-ResultantPSO"
    If ($effectivePSO -ne $null){
        $objPSO = Get-ADObject -Identity $effectivePSO -Properties *
        $effectivePSOName = $objPSO.Name
        $effectivePSOMinPwdAge = ($objPSO."msDS-MinimumPasswordAge")/ -864000000000
        $effectivePSOMaxPwdAge = ($objPSO."msDS-MaximumPasswordAge")/ -864000000000
        $effectivePSOMinPwdLength = $objPSO."msDS-MinimumPasswordLength"
        $effectivePSOComplexEnabled = $objPSO."msDS-PasswordComplexityEnabled"
        $effectivePSOPwdHistoryLength = $objPSO."msDS-PasswordHistoryLength"
        
    } Else {
        $objPSO = Get-ADObject -Identity (Get-ADRootDSE).defaultNamingContext -Properties minPwdAge,maxPwdAge,minPwdLength,pwdProperties,pwdHistoryLength
        $effectivePSOName = "Default Domain GPO"
        $effectivePSOMinPwdAge = (($objPSO.minPwdAge)/ -10000000) / 86400
        $effectivePSOMaxPwdAge = (($objPSO.maxPwdAge)/ -10000000) / 86400
        $effectivePSOMinPwdLength = $objPSO.minPwdLength
        If ($objPSO.pwdProperties -band 1) {$effectivePSOComplexEnabled = "True"} Else {$effectivePSOComplexEnabled= "False"}
        $effectivePSOPwdHistoryLength = $objPSO.pwdHistoryLength
            }
    $userInfoEntry = "" | Select "Logon Account","Effective PSO","Min/Max Days","Len","Complex","Hist"
    $userInfoEntry."Logon Account" = $sAMAccountName
    $userInfoEntry."Effective PSO" = $effectivePSOName
    $userInfoEntry."Min/Max Days" = $([string]$effectivePSOMinPwdAge + "/" + [string]$effectivePSOMaxPwdAge)
    $userInfoEntry."Len" = $effectivePSOMinPwdLength
    $userInfoEntry."Complex" = $effectivePSOComplexEnabled
    $userInfoEntry."Hist" = $effectivePSOPwdHistoryLength
    $userInfo += $userInfoEntry
}
Clear-Host
$userInfo | FT -AutoSize 
$userInfo |Export-Csv -Path "$ExportPath\Result_Policy_$FormatedDate.csv" -Delimiter ";" -NoTypeInformation;