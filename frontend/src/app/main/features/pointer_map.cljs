;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.main.features.pointer-map
  "A frontend specific helpers for work with pointer-map feature"
  (:require
   [app.common.data :as d]
   [app.common.transit :as t]
   [app.main.repo :as rp]
   [beicon.v2.core :as rx]))

(defn- resolve-pointer
  [file-id [key val :as kv]]
  (if (t/pointer? val)
    (->> (rp/cmd! :get-file-fragment {:file-id file-id :fragment-id @val})
         (rx/map #(get % :data))
         (rx/map #(vector key %)))
    (rx/of kv)))

(defn- resolve-pointers
  [file-id coll]
  (->> (rx/from (seq coll))
       (rx/merge-map (partial resolve-pointer file-id))
       (rx/reduce conj {})))

(defn resolve-pages
  "Resolves the pages of a pages index one after another, emitting a
  `[page-id page]` pair for each. The `gap-ms` pause before every page
  lets the browser paint and handle input between two decodes."
  [file-id pages-index gap-ms]
  (->> (seq pages-index)
       (map (fn [page]
              (->> (rx/of page)
                   (rx/delay gap-ms)
                   (rx/merge-map (partial resolve-pointer file-id)))))
       (apply rx/concat)))

(defn resolve-file
  "Resolves every pointer of the file data. When `page-ids` is given only
  those pages are resolved and the rest are left out of the pages index."
  ([file]
   (resolve-file file nil))
  ([{:keys [id data] :as file} page-ids]
   (let [pages-index (:pages-index data)
         wanted      (if page-ids
                       (into (d/removem (comp t/pointer? val) pages-index)
                             (select-keys pages-index page-ids))
                       pages-index)]
     (->> (rx/zip (resolve-pointers id data)
                  (resolve-pointers id wanted))
          (rx/take 1)
          (rx/map (fn [[data resolved]]
                    (let [data (assoc data :pages-index resolved)]
                      (assoc file :data data))))))))
