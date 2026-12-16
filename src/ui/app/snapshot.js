//
//  Copyright 2016-2018 The Last Pickle Ltd
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

import jQuery from "jquery";
import React from "react";
import ReactDOM from "react-dom";
import Cookies from "js-cookie";
import snapshotScreen from "jsx/snapshot-screen";
import {
  statusObservableTimer,
  clusterNames,
  logoutSubject, logoutResult, featuresSubject
} from "observable";

// Shown instead of the page when the server lacks the feature (GET /reaper/features).
function renderUnavailable() {
  ReactDOM.render(
    React.createElement('div', {className: 'alert alert-info', role: 'alert', style: {margin: '20px'}},
      'Snapshots are not available on this server. ',
      React.createElement('a', {href: 'index.html'}, 'Back to clusters')),
    document.getElementById('wrapper')
  );
}

jQuery(document).ready(function($){
  document.documentElement.setAttribute('data-theme', Cookies.get('reaper-theme'));
  
  // Set up JWT authorization header if token exists
  const token = sessionStorage.getItem('jwtToken');
  if (token) {
    // Set cookie for servlet filter access (if not already set)
    if (!Cookies.get('jwtToken')) {
      Cookies.set('jwtToken', token, { 
        expires: 1, // 1 day default
        secure: window.location.protocol === 'https:', 
        sameSite: 'Lax' 
      });
    }
    
    $.ajaxSetup({
      beforeSend: function(xhr) {
        xhr.setRequestHeader('Authorization', 'Bearer ' + token);
      }
    });
  }
  
  $.urlParam = function(name){
    let results = new RegExp('[\?&]' + name + '=([^&#]*)').exec(window.location.href);
    if (results) {
      return results[1] || 0;
    }
    else {
      return null;
    }
  }

  let currentCluster = $.urlParam('currentCluster');
  if (!currentCluster || currentCluster === "null") {
    currentCluster = 'all';
  }

  featuresSubject.take(1).subscribe(features => {
  if (!features.snapshots) {
    renderUnavailable();
    return;
  }
  ReactDOM.render(
    React.createElement(snapshotScreen, {clusterNames, currentCluster, logoutSubject: logoutSubject, logoutResult: logoutResult,
    statusObservableTimer,
    switchTheme: function(theme) {
      document.documentElement.setAttribute('data-theme', theme);
      Cookies.set('reaper-theme', theme);
    }}),
    document.getElementById('wrapper')
  );
  });


});
